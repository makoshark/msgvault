package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrSyncAlreadyRunning reports that a source cannot be modified while a sync
// run for that source is still active.
var ErrSyncAlreadyRunning = errors.New("sync already running for source")

// BeeperReanchorConversation summarizes one archived Beeper conversation for
// candidate-anchor discovery.
type BeeperReanchorConversation struct {
	ConversationID       int64
	SourceConversationID string
	Title                string
	ArchivedMessageCount int64
	LatestSentAt         sql.NullTime
}

// BeeperArchivedMessage is one archived Beeper message loaded into a bounded
// overlap window for candidate-anchor matching.
type BeeperArchivedMessage struct {
	ID                      int64
	ConversationID          int64
	SourceMessageID         string
	SentAt                  sql.NullTime
	IsFromMe                bool
	SenderID                sql.NullInt64
	SenderBeeperIdentifiers []string
	BodyText                string
	HasAttachments          bool
	Raw                     []byte
}

// BeeperMessageRekey maps one archived message row to its reassigned live
// Beeper source_message_id.
type BeeperMessageRekey struct {
	MessageID          int64
	NewSourceMessageID string
}

// BeeperReanchorApply holds the validated message rekeys and fresh sync state
// committed atomically when re-anchoring a Beeper source.
type BeeperReanchorApply struct {
	Rekeys        []BeeperMessageRekey
	SyncStateJSON string
}

// BeeperReanchorApplyResult reports the committed counts from ApplyBeeperReanchor.
type BeeperReanchorApplyResult struct {
	SyncRunID    int64
	RetiredCount int64
	RekeyedCount int64
}

// ListBeeperConversationsForReanchor returns all non-archival conversations for
// sourceID with their live archived message counts and newest message timestamps.
func (s *Store) ListBeeperConversationsForReanchor(
	ctx context.Context,
	sourceID int64,
) ([]BeeperReanchorConversation, error) {
	rows, err := s.db.QueryContext(ctx, s.Rebind(`
		SELECT c.id, c.source_conversation_id, COALESCE(c.title, ''),
		       COUNT(m.id) AS archived_count,
		       MAX(m.sent_at) AS latest_sent_at
		FROM conversations c
		LEFT JOIN messages m
		  ON m.conversation_id = c.id
		 AND m.source_id = c.source_id
		 AND m.deleted_at IS NULL
		 AND m.deleted_from_source_at IS NULL
		 AND NOT EXISTS (
		     SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = m.id
		 )
		WHERE c.source_id = ?
		  AND c.source_conversation_id IS NOT NULL
		  AND c.source_conversation_id <> ''
		  AND c.source_conversation_id NOT LIKE 'msgvault-archive:%'
		GROUP BY c.id, c.source_conversation_id, c.title
		ORDER BY CASE WHEN MAX(m.sent_at) IS NULL THEN 1 ELSE 0 END,
		         MAX(m.sent_at) DESC,
		         c.id DESC
	`), sourceID)
	if err != nil {
		return nil, fmt.Errorf("list beeper conversations for reanchor: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []BeeperReanchorConversation
	for rows.Next() {
		var conv BeeperReanchorConversation
		var latest nullableTimestamp
		if err := rows.Scan(
			&conv.ConversationID,
			&conv.SourceConversationID,
			&conv.Title,
			&conv.ArchivedMessageCount,
			&latest,
		); err != nil {
			return nil, fmt.Errorf("scan beeper conversation for reanchor: %w", err)
		}
		if latest.Valid {
			conv.LatestSentAt = sql.NullTime{Time: latest.Time, Valid: true}
		}
		out = append(out, conv)
	}
	return out, rows.Err()
}

// ListBeeperConversationRecentMessagesForReanchor loads up to limit of the most
// recently archived non-tombstoned messages in one Beeper conversation, along
// with their verbatim beeper_json payloads.
func (s *Store) ListBeeperConversationRecentMessagesForReanchor(
	ctx context.Context,
	sourceID, conversationID int64,
	limit int,
) ([]BeeperArchivedMessage, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, s.Rebind(`
		SELECT m.id, m.conversation_id, COALESCE(m.source_message_id, ''),
		       m.sent_at, COALESCE(m.is_from_me, FALSE), m.sender_id,
		       COALESCE(m.has_attachments, FALSE),
		       r.raw_data, r.compression
		FROM messages m
		LEFT JOIN message_raw r ON r.message_id = m.id AND r.raw_format = 'beeper_json'
		WHERE m.source_id = ?
		  AND m.conversation_id = ?
		  AND m.sent_at IS NOT NULL
		  AND m.deleted_at IS NULL
		  AND m.deleted_from_source_at IS NULL
		  AND NOT EXISTS (
		      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = m.id
		  )
		ORDER BY m.sent_at DESC, m.id DESC
		LIMIT ?
	`), sourceID, conversationID, limit)
	if err != nil {
		return nil, fmt.Errorf("list recent beeper messages for reanchor: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []BeeperArchivedMessage
	for rows.Next() {
		msg, err := scanBeeperArchivedMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if len(out[i].Raw) == 0 {
			if err := s.hydrateBeeperArchivedFallback(ctx, &out[i]); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// GetBeeperArchivedMessageByID loads one archived Beeper message in the given
// source and conversation for explicit operator resolution.
func (s *Store) GetBeeperArchivedMessageByID(
	ctx context.Context,
	sourceID, conversationID, messageID int64,
) (*BeeperArchivedMessage, error) {
	row := s.db.QueryRowContext(ctx, s.Rebind(`
		SELECT m.id, m.conversation_id, COALESCE(m.source_message_id, ''),
		       m.sent_at, COALESCE(m.is_from_me, FALSE), m.sender_id,
		       COALESCE(m.has_attachments, FALSE),
		       r.raw_data, r.compression
		FROM messages m
		LEFT JOIN message_raw r ON r.message_id = m.id AND r.raw_format = 'beeper_json'
		WHERE m.source_id = ?
		  AND m.conversation_id = ?
		  AND m.id = ?
		  AND m.deleted_at IS NULL
		  AND NOT EXISTS (
		      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = m.id
		  )
	`), sourceID, conversationID, messageID)
	msg, err := scanBeeperArchivedMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, sql.ErrNoRows
	}
	if err != nil {
		return nil, fmt.Errorf("load beeper archived message %d: %w", messageID, err)
	}
	if len(msg.Raw) == 0 {
		if err := s.hydrateBeeperArchivedFallback(ctx, &msg); err != nil {
			return nil, err
		}
	}
	return &msg, nil
}

// HasInvalidatedBeeperMessages reports whether sourceID currently has any
// active archived messages whose source_message_id was retired during a Beeper
// re-anchor.
func (s *Store) HasInvalidatedBeeperMessages(ctx context.Context, sourceID int64) (bool, error) {
	var exists bool
	if err := s.db.QueryRowContext(ctx, s.Rebind(`
		SELECT EXISTS (
			SELECT 1
			FROM messages m
			WHERE m.source_id = ?
			  AND m.source_message_id LIKE 'msgvault-invalidated:%'
			  AND m.deleted_at IS NULL
			  AND m.deleted_from_source_at IS NULL
			  AND NOT EXISTS (
			      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = m.id
			  )
		)
	`), sourceID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check invalidated beeper messages for source %d: %w", sourceID, err)
	}
	return exists, nil
}

// FindInvalidatedBeeperMessagesInRange loads retired (msgvault-invalidated:*)
// archived messages in one conversation whose sent_at falls within
// [minSentAt, maxSentAt], hydrated for stable-identifier matching.
func (s *Store) FindInvalidatedBeeperMessagesInRange(
	ctx context.Context,
	sourceID, conversationID int64,
	minSentAt, maxSentAt time.Time,
) ([]BeeperArchivedMessage, error) {
	// Pad the SQL range by 1s on each side in UTC so SQLite text timestamp
	// comparisons never miss boundary rows with fractional seconds; callers
	// enforce the exact time.Time tolerance in Go.
	lo := minSentAt.UTC().Add(-time.Second).Truncate(time.Second)
	hi := maxSentAt.UTC().Add(2 * time.Second).Truncate(time.Second)
	rows, err := s.db.QueryContext(ctx, s.Rebind(`
		SELECT m.id, m.conversation_id, COALESCE(m.source_message_id, ''),
		       m.sent_at, COALESCE(m.is_from_me, FALSE), m.sender_id,
		       COALESCE(m.has_attachments, FALSE),
		       r.raw_data, r.compression
		FROM messages m
		LEFT JOIN message_raw r ON r.message_id = m.id AND r.raw_format = 'beeper_json'
		WHERE m.source_id = ?
		  AND m.conversation_id = ?
		  AND m.source_message_id LIKE 'msgvault-invalidated:%'
		  AND m.sent_at IS NOT NULL
		  AND m.sent_at >= ?
		  AND m.sent_at <= ?
		  AND m.deleted_at IS NULL
		  AND m.deleted_from_source_at IS NULL
		  AND NOT EXISTS (
		      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = m.id
		  )
		ORDER BY m.sent_at DESC, m.id DESC
	`), sourceID, conversationID, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("find invalidated beeper messages in range: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []BeeperArchivedMessage
	for rows.Next() {
		msg, err := scanBeeperArchivedMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if len(out[i].Raw) == 0 {
			if err := s.hydrateBeeperArchivedFallback(ctx, &out[i]); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// RekeyInvalidatedBeeperMessage rebinds one retired (msgvault-invalidated:*)
// archived message row on sourceID to its verified live Beeper source_message_id
// and keeps any docbank media occurrence links aligned with the updated ID.
func (s *Store) RekeyInvalidatedBeeperMessage(
	ctx context.Context,
	sourceID, messageID int64,
	newSourceMessageID string,
) (bool, error) {
	if messageID <= 0 {
		return false, fmt.Errorf("invalid archived message ID %d", messageID)
	}
	if strings.TrimSpace(newSourceMessageID) == "" ||
		strings.HasPrefix(newSourceMessageID, "msgvault-invalidated:") ||
		strings.HasPrefix(newSourceMessageID, "msgvault-archive:") {
		return false, fmt.Errorf("invalid live message ID %q for message %d", newSourceMessageID, messageID)
	}
	var rekeyed bool
	err := s.withTxContext(ctx, func(tx *loggedTx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE messages
			SET source_message_id = ?
			WHERE id = ?
			  AND source_id = ?
			  AND source_message_id LIKE 'msgvault-invalidated:%'
			  AND NOT EXISTS (
			      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = messages.id
			  )
		`, newSourceMessageID, messageID, sourceID)
		if err != nil {
			return fmt.Errorf("rekey invalidated beeper message %d to %q: %w", messageID, newSourceMessageID, err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("count rekeyed invalidated beeper message %d: %w", messageID, err)
		}
		if affected != 1 {
			return nil
		}
		rekeyed = true
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
			UPDATE beeper_media_occurrences
			SET source_message_id = ?, updated_at = %s
			WHERE source_type = 'beeper'
			  AND message_id = ?
			  AND source_message_id <> ?
		`, s.dialect.Now()), newSourceMessageID, messageID, newSourceMessageID); err != nil {
			return fmt.Errorf("sync beeper media occurrence for rekeyed message %d: %w", messageID, err)
		}
		return nil
	})
	return rekeyed, err
}

func scanBeeperArchivedMessage(sc scanner) (BeeperArchivedMessage, error) {
	var msg BeeperArchivedMessage
	var raw []byte
	var compression sql.NullString
	if err := sc.Scan(
		&msg.ID,
		&msg.ConversationID,
		&msg.SourceMessageID,
		&msg.SentAt,
		&msg.IsFromMe,
		&msg.SenderID,
		&msg.HasAttachments,
		&raw,
		&compression,
	); err != nil {
		return msg, err
	}
	if raw != nil {
		decoded, err := decodeMessageRaw(raw, compression)
		switch {
		case errors.Is(err, ErrInvalidMessageRaw):
			// Leave Raw nil so fallback fields are loaded by PK.
		case err != nil:
			return msg, fmt.Errorf("decode raw for message %d: %w", msg.ID, err)
		default:
			msg.Raw = decoded
		}
	}
	return msg, nil
}

// hydrateBeeperArchivedFallback loads primary-key body text and stable Beeper
// participant identifiers when a legacy archived row has no beeper_json blob.
func (s *Store) hydrateBeeperArchivedFallback(ctx context.Context, msg *BeeperArchivedMessage) error {
	var body sql.NullString
	err := s.db.QueryRowContext(ctx, s.Rebind(
		`SELECT body_text FROM message_bodies WHERE message_id = ?`,
	), msg.ID).Scan(&body)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("load fallback body for message %d: %w", msg.ID, err)
	}
	msg.BodyText = body.String
	if !msg.SenderID.Valid {
		return nil
	}
	rows, err := s.db.QueryContext(ctx, s.Rebind(`
		SELECT identifier_value
		FROM participant_identifiers
		WHERE participant_id = ? AND identifier_type = 'beeper'
		ORDER BY identifier_value
	`), msg.SenderID.Int64)
	if err != nil {
		return fmt.Errorf("load fallback beeper identifiers for participant %d: %w", msg.SenderID.Int64, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return err
		}
		msg.SenderBeeperIdentifiers = append(msg.SenderBeeperIdentifiers, value)
	}
	return rows.Err()
}

// ApplyBeeperReanchor atomically retires obsolete pre-reanchor message IDs on a
// Beeper source, binds verified overlap messages to their reassigned live IDs,
// records a completed sync baseline with the new SyncState, and clears the
// source's re-anchor marker. All archived history and source identity remain
// intact.
func (s *Store) ApplyBeeperReanchor(
	ctx context.Context,
	sourceID int64,
	req BeeperReanchorApply,
) (BeeperReanchorApplyResult, error) {
	var result BeeperReanchorApplyResult
	if strings.TrimSpace(req.SyncStateJSON) == "" {
		return result, errors.New("sync state JSON is required for Beeper re-anchor")
	}
	seenMsg := make(map[int64]struct{}, len(req.Rekeys))
	seenLive := make(map[string]struct{}, len(req.Rekeys))
	for _, rk := range req.Rekeys {
		if rk.MessageID <= 0 {
			return result, fmt.Errorf("invalid archived message ID %d in re-anchor plan", rk.MessageID)
		}
		if strings.TrimSpace(rk.NewSourceMessageID) == "" {
			return result, fmt.Errorf("empty live message ID for archived message %d", rk.MessageID)
		}
		if strings.HasPrefix(rk.NewSourceMessageID, "msgvault-invalidated:") ||
			strings.HasPrefix(rk.NewSourceMessageID, "msgvault-archive:") {
			return result, fmt.Errorf("invalid live message ID %q for archived message %d", rk.NewSourceMessageID, rk.MessageID)
		}
		if _, dup := seenMsg[rk.MessageID]; dup {
			return result, fmt.Errorf("duplicate archived message ID %d in re-anchor plan", rk.MessageID)
		}
		if _, dup := seenLive[rk.NewSourceMessageID]; dup {
			return result, fmt.Errorf("duplicate live message ID %q in re-anchor plan", rk.NewSourceMessageID)
		}
		seenMsg[rk.MessageID] = struct{}{}
		seenLive[rk.NewSourceMessageID] = struct{}{}
	}

	err := s.runMaintenance(ctx, func(ctx context.Context, tx *loggedTx) error {
		if err := lockSourceMaintenance(ctx, tx); err != nil {
			return err
		}
		if err := s.lockSyncSourceTx(ctx, tx, sourceID); err != nil {
			return err
		}
		settings, err := sourceSettingsWith(ctx, tx, sourceID)
		if err != nil {
			return err
		}
		if settings.MergedIntoSourceID != 0 {
			return fmt.Errorf("source %d: %w", sourceID, ErrSourceRetired)
		}
		var sourceType, sourceIdentifier string
		if err := tx.QueryRowContext(ctx, `SELECT source_type, identifier FROM sources WHERE id = ?`, sourceID).Scan(&sourceType, &sourceIdentifier); err != nil {
			return err
		}
		if sourceType != "beeper" {
			return fmt.Errorf("%w: re-anchor requires a Beeper source", ErrSourceSettingsInvalid)
		}
		var running bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sync_runs WHERE source_id = ? AND status = 'running')`, sourceID).Scan(&running); err != nil {
			return fmt.Errorf("check active sync runs: %w", err)
		}
		if running {
			return fmt.Errorf("source %d: %w", sourceID, ErrSyncAlreadyRunning)
		}

		// Step 1: Retire all non-archival source_message_ids on this source to
		// row-unique synthetic keys first so reassigned live IDs can never
		// collide with or overwrite historical rows, while preserving the first
		// provider message ID in messages.metadata so retained media/transcript
		// envelopes continue matching their original beeper_json payloads.
		retireMetadataExpr := `
			CASE
				WHEN json_valid(metadata) AND json_type(metadata) = 'object'
				 AND COALESCE(json_extract(metadata, '$.beeper_original_source_message_id'), '') <> '' THEN metadata
				ELSE json_set(
					CASE WHEN json_valid(metadata) AND json_type(metadata) = 'object' THEN metadata ELSE '{}' END,
					'$.beeper_original_source_message_id', source_message_id
				)
			END`
		if s.IsPostgreSQL() {
			retireMetadataExpr = `
			CASE
				WHEN jsonb_typeof(metadata) = 'object'
				 AND COALESCE(metadata->>'beeper_original_source_message_id', '') <> '' THEN metadata
				ELSE jsonb_set(
					CASE WHEN jsonb_typeof(metadata) = 'object' THEN metadata ELSE '{}'::jsonb END,
					'{beeper_original_source_message_id}',
					to_jsonb(source_message_id::text),
					true
				)
			END`
		}
		retiredRes, err := tx.ExecContext(ctx, fmt.Sprintf(`
			UPDATE messages
			SET metadata = %s,
			    source_message_id = 'msgvault-invalidated:' || CAST(id AS TEXT)
			WHERE source_id = ?
			  AND source_message_id IS NOT NULL
			  AND source_message_id NOT LIKE 'msgvault-invalidated:%%'
			  AND source_message_id NOT LIKE 'msgvault-archive:%%'
			  AND NOT EXISTS (
			      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = messages.id
			  )
		`, retireMetadataExpr), sourceID)
		if err != nil {
			return fmt.Errorf("retire obsolete beeper message IDs: %w", err)
		}
		retiredCount, err := retiredRes.RowsAffected()
		if err != nil {
			return fmt.Errorf("count retired beeper message IDs: %w", err)
		}
		result.RetiredCount = retiredCount

		// Step 2: Bind verified overlap messages to their reassigned live IDs.
		for _, rk := range req.Rekeys {
			res, err := tx.ExecContext(ctx, `
				UPDATE messages
				SET source_message_id = ?
				WHERE source_id = ?
				  AND id = ?
				  AND NOT EXISTS (
				      SELECT 1 FROM source_merge_archive_only_messages am WHERE am.message_id = messages.id
				  )
			`, rk.NewSourceMessageID, sourceID, rk.MessageID)
			if err != nil {
				return fmt.Errorf("rekey archived message %d to %q: %w", rk.MessageID, rk.NewSourceMessageID, err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("verify rekey of message %d: %w", rk.MessageID, err)
			}
			if affected != 1 {
				return fmt.Errorf("archived message %d not found on source %d", rk.MessageID, sourceID)
			}
			result.RekeyedCount++
		}

		// Step 2b: Keep docbank media occurrence links aligned with retired and
		// rebound message IDs so retained audio and transcripts stay searchable
		// and processable without re-fetching.
		now := s.dialect.Now()
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
			UPDATE beeper_media_occurrences
			SET source_message_id = (
				SELECT m.source_message_id
				FROM messages m
				WHERE m.id = beeper_media_occurrences.message_id
				  AND m.source_id = ?
			),
			    updated_at = %s
			WHERE source_type = 'beeper'
			  AND source_identifier = ?
			  AND message_id > 0
			  AND EXISTS (
				SELECT 1 FROM messages m
				WHERE m.id = beeper_media_occurrences.message_id
				  AND m.source_id = ?
				  AND m.source_message_id IS NOT NULL
				  AND m.source_message_id <> ''
				  AND m.source_message_id <> beeper_media_occurrences.source_message_id
			  )
		`, now), sourceID, sourceIdentifier, sourceID); err != nil {
			return fmt.Errorf("repair beeper media occurrence message IDs: %w", err)
		}

		// Step 3: Record the re-anchored sync state as the authoritative
		// completed baseline so subsequent syncs verify the new anchors and
		// resume from the re-anchored cursors.
		var syncRunID int64
		if err := tx.QueryRowContext(ctx, fmt.Sprintf(`
			INSERT INTO sync_runs (
				source_id, sync_type, started_at, completed_at, status,
				messages_processed, messages_added, messages_updated, errors_count,
				cursor_after
			)
			VALUES (?, 'beeper', %s, %s, 'completed', 0, 0, ?, 0, ?)
			RETURNING id
		`, now, now), sourceID, result.RekeyedCount, req.SyncStateJSON).Scan(&syncRunID); err != nil {
			return fmt.Errorf("record beeper re-anchor sync baseline: %w", err)
		}
		result.SyncRunID = syncRunID

		// Step 4: Clear the source's re-anchor marker atomically.
		if _, err := tx.ExecContext(ctx, `DELETE FROM archive_metadata WHERE key = ?`, BeeperReanchorMarkerKey(sourceID)); err != nil {
			return fmt.Errorf("clear beeper re-anchor marker: %w", err)
		}
		return nil
	})
	return result, err
}
