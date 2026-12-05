package messageimport

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.kenn.io/msgvault/internal/store"
)

// BatchResult counts what ImportBatch did.
type BatchResult struct {
	SourceID  int64
	Created   int
	Updated   int
	Unchanged int
	// Attachments counts files stored with messages; AttachmentsMissing those
	// that could not be read (AttachmentErrors says why).
	Attachments        int
	AttachmentsMissing int
	AttachmentErrors   []string
}

// ImportBatch stores many messages of one source. Each message gets the same
// validation, IDs, unchanged-message check and sender resolution as Import;
// source setup, identity confirmation, the sync run and conversation stats
// happen once per call, and writes commit batchSize messages at a time.
// A message with attachments is always written, so its files are added to
// a message stored earlier without them.
func ImportBatch(ctx context.Context, st *store.Store, items []BatchItem, opts BatchOptions, progress func(BatchResult)) (BatchResult, error) {
	var result BatchResult
	if len(items) == 0 {
		return result, nil
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = 500
	}
	snapshots := make([]Snapshot, len(items))
	for i, item := range items {
		normalized, err := item.Request.Normalize()
		if err != nil {
			return result, fmt.Errorf("message %d: %w", i+1, err)
		}
		snapshot, err := BuildSnapshot(normalized)
		if err != nil {
			return result, fmt.Errorf("message %d: %w", i+1, err)
		}
		if i > 0 && snapshot.SourceIdentifier != snapshots[0].SourceIdentifier {
			return result, errors.New("all messages in a batch must share source.identifier")
		}
		snapshots[i] = snapshot
	}

	first := snapshots[0]
	source, err := st.GetOrCreateSourceContext(ctx, SourceType, first.SourceIdentifier)
	if err != nil {
		return result, fmt.Errorf("resolve message import source: %w", err)
	}
	result.SourceID = source.ID
	displayName := first.SourceDisplayName
	if displayName == "" && (!source.DisplayName.Valid || strings.TrimSpace(source.DisplayName.String) == "") {
		displayName = first.SourceIdentifier
	}
	if displayName != "" && (!source.DisplayName.Valid || source.DisplayName.String != displayName) {
		if err := st.UpdateSourceDisplayNameContext(ctx, source.ID, displayName); err != nil &&
			!errors.Is(err, store.ErrSourceSettingsInvalid) {
			return result, fmt.Errorf("update message import source display name: %w", err)
		}
	}
	if err := st.AddAccountIdentityAndRefreshMessageAttributionContext(
		ctx, source.ID, first.AccountEmail, "account-email", "",
	); err != nil {
		return result, fmt.Errorf("confirm message import source identity: %w", err)
	}

	syncID, err := st.StartSyncContext(ctx, source.ID, SourceType)
	if err != nil {
		return result, fmt.Errorf("start message import sync: %w", err)
	}
	sst := st.ScopedToSync(source.ID, syncID)
	checkpoint := &store.Checkpoint{}
	fail := func(err error) (BatchResult, error) {
		// Record the failed run even when the caller canceled.
		if failErr := sst.FailSyncWithCheckpointContext(context.WithoutCancel(ctx), syncID, err.Error(), checkpoint); failErr != nil {
			err = errors.Join(err, failErr)
		}
		return result, err
	}

	senders := make(map[MessageImportSender]int64)
	for start := 0; start < len(snapshots); start += batchSize {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		end := min(start+batchSize, len(snapshots))
		chunk := snapshots[start:end]
		files := items[start:end]
		ids := make([]string, len(chunk))
		for i, snapshot := range chunk {
			ids[i] = snapshot.SourceMessageID
		}
		existing, err := sst.MessageMetadataBatch(ctx, source.ID, ids)
		if err != nil {
			return fail(fmt.Errorf("lookup existing messages: %w", err))
		}
		var batch []*store.MessagePersistData
		created := 0
		for j, snapshot := range chunk {
			prior, existed := existing[snapshot.SourceMessageID]
			if existed && len(files[j].Attachments) == 0 && storedMatches(ctx, sst, prior, snapshot) {
				result.Unchanged++
				continue
			}
			senderID, ok := senders[snapshot.Sender]
			if !ok {
				if senderID, err = resolveSender(ctx, sst, snapshot); err != nil {
					return fail(err)
				}
				senders[snapshot.Sender] = senderID
			}
			data := persistData(source.ID, snapshot, senderID)
			if data.Attachments, err = prepareAttachments(ctx, st, opts, files[j].Attachments, &result); err != nil {
				return fail(err)
			}
			batch = append(batch, data)
			if !existed {
				created++
			}
		}
		if len(batch) > 0 {
			if _, err := sst.PersistTelegramMessagesContext(ctx, batch); err != nil {
				return fail(fmt.Errorf("persist messages: %w", err))
			}
		}
		result.Created += created
		result.Updated += len(batch) - created
		checkpoint.MessagesProcessed = int64(result.Created + result.Updated + result.Unchanged)
		checkpoint.MessagesAdded = int64(result.Created)
		checkpoint.MessagesUpdated = int64(result.Updated)
		if err := sst.UpdateSyncCheckpointContext(ctx, syncID, checkpoint); err != nil {
			return fail(fmt.Errorf("checkpoint message import sync: %w", err))
		}
		if progress != nil {
			progress(result)
		}
	}
	if err := sst.RecomputeConversationStatsContext(ctx, source.ID); err != nil {
		return fail(fmt.Errorf("recompute conversation stats: %w", err))
	}
	if err := sst.CompleteSyncContext(ctx, syncID, ""); err != nil {
		return result, fmt.Errorf("complete message import sync: %w", err)
	}
	return result, nil
}
