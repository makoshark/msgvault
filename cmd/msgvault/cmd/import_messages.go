package cmd

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/msgvault/internal/messageimport"
)

func newImportMessagesCmd() *cobra.Command {
	var batchSize int
	cmd := &cobra.Command{
		Use:   "import-messages <file.jsonl>",
		Short: "Import many messages in the message import API's format",
		Long: `Import messages from a JSON-lines file. Each line is one request body of
POST /api/v1/import/message ({"source": {...}, "message": {...}}), plus an
optional "attachments" list of local files to store with the message:
  "attachments": [{"path": "/files/photo.jpg", "filename": "photo.jpg",
                   "mime_type": "image/jpeg", "id": "F0123"}]
Only "path" is required. The type defaults from the file name; "id" keeps a
re-import updating the same attachment (default: the content hash). A file
that cannot be read is reported and skipped; the message is still stored.

Messages are stored exactly as the API stores them (same validation, IDs and
unchanged-message check; a message with attachments is always rewritten), but
in batched transactions, with source setup and conversation stats done once
per source. Re-running the same file is safe.

Examples:
  msgvault import-messages irc-lines.jsonl
`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !isDaemonCLISubprocess() {
				return runDaemonCLICommandHTTPFromCobraWithLocalFiles(cmd, args)
			}
			return runImportMessages(cmd, args[0], batchSize)
		},
	}
	cmd.Flags().IntVar(&batchSize, "batch-size", 500, "messages per transaction")
	return cmd
}

func runImportMessages(cmd *cobra.Command, path string, batchSize int) error {
	state := invocationFromCommand(cmd)
	if state == nil || state.cfg == nil {
		return errors.New("configuration is unavailable")
	}
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	bySource := map[string][]messageimport.BatchItem{}
	var order []string
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1<<20), 16<<20)
	line := 0
	for scanner.Scan() {
		line++
		if len(scanner.Bytes()) == 0 {
			continue
		}
		var req messageimport.BatchItem
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			return fmt.Errorf("%s line %d: %w", path, line, err)
		}
		id := req.Source.Identifier
		if _, ok := bySource[id]; !ok {
			order = append(order, id)
		}
		bySource[id] = append(bySource[id], req)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}

	s, cleanup, err := openWritableStoreAndInitForIngestInvocation(cmd.Context(), state)
	if err != nil {
		return err
	}
	defer cleanup()
	ctx, stop := withInterruptCancel(cmd, "\nInterrupted. Re-run to continue.")
	defer stop()

	out := cmd.OutOrStdout()
	start := time.Now()
	var total messageimport.BatchResult
	for _, id := range order {
		reqs := bySource[id]
		_, _ = fmt.Fprintf(out, "Importing %d messages into source %q\n", len(reqs), id)
		opts := messageimport.BatchOptions{BatchSize: batchSize, AttachmentsDir: state.cfg.AttachmentsDir()}
		res, err := messageimport.ImportBatch(ctx, s, reqs, opts, func(r messageimport.BatchResult) {
			_, _ = fmt.Fprintf(out, "\r  %d/%d (created %d, updated %d, unchanged %d)",
				r.Created+r.Updated+r.Unchanged, len(reqs), r.Created, r.Updated, r.Unchanged)
		})
		_, _ = fmt.Fprintln(out)
		total.Created += res.Created
		total.Updated += res.Updated
		total.Unchanged += res.Unchanged
		total.Attachments += res.Attachments
		total.AttachmentsMissing += res.AttachmentsMissing
		for _, e := range res.AttachmentErrors {
			_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "attachment not stored: %s\n", e)
		}
		if err != nil {
			return fmt.Errorf("import source %q: %w", id, err)
		}
	}
	_, _ = fmt.Fprintf(out, "Import complete in %s: %d created, %d updated, %d unchanged\n",
		time.Since(start).Round(time.Second), total.Created, total.Updated, total.Unchanged)
	if total.Attachments+total.AttachmentsMissing > 0 {
		_, _ = fmt.Fprintf(out, "Attachments: %d stored, %d not stored\n", total.Attachments, total.AttachmentsMissing)
	}
	return nil
}

func init() {
	rootCmd.AddCommand(newImportMessagesCmd())
}
