package messageimport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strings"

	"go.kenn.io/msgvault/internal/attachmentpolicy"
	"go.kenn.io/msgvault/internal/attachmentstore"
	"go.kenn.io/msgvault/internal/export"
	"go.kenn.io/msgvault/internal/store"
)

// DefaultMaxAttachmentSize matches the Signal importer's limit.
const DefaultMaxAttachmentSize = 100 * 1024 * 1024

// Attachment is a local file stored with an imported message. Only the
// import-messages command accepts it; the HTTP API does not read local paths.
type Attachment struct {
	Path     string `json:"path"`
	Filename string `json:"filename,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
	// ID names the file within its message (a provider file ID, say) so a
	// re-import updates the same attachment. Default: the content hash.
	ID string `json:"id,omitempty"`
}

// BatchItem is one import-messages line: an API request plus local files.
type BatchItem struct {
	Request
	Attachments []Attachment `json:"attachments,omitempty"`
}

// BatchOptions configures ImportBatch.
type BatchOptions struct {
	BatchSize         int
	AttachmentsDir    string
	MaxAttachmentSize int64
}

// prepareAttachments stores each file in the archive's attachment store and
// returns the writes for those it stored. Unreadable files are counted, not fatal.
func prepareAttachments(ctx context.Context, st *store.Store, opts BatchOptions, files []Attachment, result *BatchResult) ([]store.AttachmentWrite, error) {
	var writes []store.AttachmentWrite
	for _, f := range files {
		if opts.AttachmentsDir == "" {
			return nil, errors.New("attachments need an attachments directory")
		}
		storagePath, hash, size, err := storeAttachmentFile(ctx, st, opts, f.Path)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			result.AttachmentsMissing++
			result.AttachmentErrors = append(result.AttachmentErrors, fmt.Sprintf("%s: %v", f.Path, err))
			continue
		}
		name := f.Filename
		if name == "" {
			name = filepath.Base(f.Path)
		}
		mimeType := f.MIMEType
		if mimeType == "" {
			mimeType = mime.TypeByExtension(strings.ToLower(filepath.Ext(name)))
			if i := strings.Index(mimeType, ";"); i >= 0 {
				mimeType = mimeType[:i]
			}
		}
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
		key := f.ID
		if key == "" {
			key = hash
		}
		writes = append(writes, store.AttachmentWrite{
			Filename: name, MIMEType: mimeType, StoragePath: storagePath, ContentHash: hash, Size: size,
			MediaType: attachmentpolicy.MediaType(strings.ToLower(mimeType)),
			Role:      store.AttachmentRoleStandalone, RoleSource: store.AttachmentRoleSourceImporterSemantics,
			SourcePartKey: "import:attachment:" + key,
		})
		result.Attachments++
	}
	return writes, nil
}

// storeAttachmentFile stores a file content-addressed, reusing bytes the
// archive already holds (same steps as the Signal importer).
func storeAttachmentFile(ctx context.Context, st *store.Store, opts BatchOptions, path string) (string, string, int64, error) {
	maxSize := opts.MaxAttachmentSize
	if maxSize <= 0 {
		maxSize = DefaultMaxAttachmentSize
	}
	hash, size, err := export.HashAttachmentSource(ctx, path, maxSize)
	if err != nil {
		return "", "", 0, err
	}
	blobs, err := attachmentstore.New(store.NewPackCatalog(st), opts.AttachmentsDir)
	if err != nil {
		return "", hash, size, err
	}
	defer func() { _ = blobs.Close() }()
	reader, _, err := blobs.OpenStream(ctx, hash)
	if err == nil {
		_, readErr := io.Copy(io.Discard, reader)
		if err := errors.Join(readErr, reader.Close()); err != nil {
			return "", hash, size, err
		}
		return hash[:2] + "/" + hash, hash, size, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", hash, size, err
	}
	return export.StoreAttachmentFromPathVerified(ctx, opts.AttachmentsDir, path, hash, size, maxSize)
}

// AttachFile stores one local file and attaches it to an archived message.
func AttachFile(ctx context.Context, st *store.Store, opts BatchOptions, messageID int64, file Attachment) error {
	var result BatchResult
	writes, err := prepareAttachments(ctx, st, opts, []Attachment{file}, &result)
	if err != nil {
		return err
	}
	if len(writes) == 0 {
		return fmt.Errorf("attachment not stored: %s", result.AttachmentErrors[0])
	}
	if err := st.UpsertAttachmentRecord(ctx, messageID, writes[0]); err != nil {
		return fmt.Errorf("attach to message %d: %w", messageID, err)
	}
	return st.RecomputeMessageAttachmentStatsContext(ctx, messageID)
}
