package messageimport

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/msgvault/internal/testutil"
)

func TestImportBatchStoresAttachments(t *testing.T) {
	require := require.New(t)
	st := testutil.NewTestStore(t)
	dir := t.TempDir()
	photo := filepath.Join(dir, "photo.jpg")
	require.NoError(os.WriteFile(photo, []byte("\xff\xd8\xff\xe0 synthetic jpeg"), 0o600))
	item := BatchItem{Request: validRequest(t), Attachments: []Attachment{
		{Path: photo, ID: "F1"},
		{Path: filepath.Join(dir, "missing.png")},
	}}
	opts := BatchOptions{AttachmentsDir: filepath.Join(dir, "attachments")}

	res, err := ImportBatch(t.Context(), st, []BatchItem{item}, opts, nil)
	require.NoError(err)
	assert.Equal(t, 1, res.Created)
	assert.Equal(t, 1, res.Attachments)
	assert.Equal(t, 1, res.AttachmentsMissing)
	require.Len(res.AttachmentErrors, 1)

	type row struct {
		name, mimeType, mediaType string
		size                      int64
	}
	rows := func() []row {
		r, err := st.DB().QueryContext(t.Context(), `
			SELECT a.filename, a.mime_type, a.media_type, a.size FROM attachments a
			WHERE EXISTS (SELECT 1 FROM messages m WHERE m.id = a.message_id AND m.source_message_id = 'entry-42')`)
		require.NoError(err)
		defer func() { _ = r.Close() }()
		var out []row
		for r.Next() {
			var x row
			require.NoError(r.Scan(&x.name, &x.mimeType, &x.mediaType, &x.size))
			out = append(out, x)
		}
		require.NoError(r.Err())
		return out
	}
	want := []row{{"photo.jpg", "image/jpeg", "image", 19}}
	assert.Equal(t, want, rows())
	var has bool
	require.NoError(st.DB().QueryRowContext(t.Context(),
		`SELECT has_attachments FROM messages WHERE source_message_id = 'entry-42'`).Scan(&has))
	assert.True(t, has)

	// Re-importing updates the same attachment instead of adding another.
	item.Attachments = item.Attachments[:1]
	res, err = ImportBatch(t.Context(), st, []BatchItem{item}, opts, nil)
	require.NoError(err)
	assert.Equal(t, 1, res.Updated)
	assert.Equal(t, want, rows())
}

func TestAttachFileAddsToAnExistingMessage(t *testing.T) {
	require := require.New(t)
	st := testutil.NewTestStore(t)
	dir := t.TempDir()
	opts := BatchOptions{AttachmentsDir: filepath.Join(dir, "attachments")}
	res, err := ImportBatch(t.Context(), st, []BatchItem{{Request: validRequest(t)}}, opts, nil)
	require.NoError(err)
	require.Equal(1, res.Created)
	var id int64
	require.NoError(st.DB().QueryRowContext(t.Context(),
		`SELECT id FROM messages WHERE source_message_id = 'entry-42'`).Scan(&id))
	jpg := filepath.Join(dir, "copy.jpg")
	require.NoError(os.WriteFile(jpg, []byte("\xff\xd8\xff\xe0 copy"), 0o600))

	for range 2 { // the same --id updates rather than adds
		require.NoError(AttachFile(t.Context(), st, opts, id, Attachment{Path: jpg, ID: "copy"}))
	}
	var n int
	var has bool
	require.NoError(st.DB().QueryRowContext(t.Context(),
		`SELECT COUNT(*) FROM attachments WHERE message_id = ?`, id).Scan(&n))
	require.NoError(st.DB().QueryRowContext(t.Context(),
		`SELECT has_attachments FROM messages WHERE id = ?`, id).Scan(&has))
	assert.Equal(t, 1, n)
	assert.True(t, has)
	assert.Error(t, AttachFile(t.Context(), st, opts, id, Attachment{Path: filepath.Join(dir, "missing.jpg")}))
}
