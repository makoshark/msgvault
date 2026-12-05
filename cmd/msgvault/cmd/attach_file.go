package cmd

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/spf13/cobra"
	"go.kenn.io/msgvault/internal/messageimport"
)

func newAttachFileCmd() *cobra.Command {
	var filename, mimeType, id string
	cmd := &cobra.Command{
		Use:   "attach-file <message-id> <file>",
		Short: "Add a local file as an attachment of an archived message",
		Long: `Store a local file in the attachment store and attach it to an archived
message, for example a JPEG copy of a HEIC photo that visual search cannot read.
Existing attachments are left as they are. Running it again with the same --id
updates that attachment instead of adding another.

Examples:
  msgvault attach-file 4512 photo.heic.jpg --id photo-jpeg
`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !isDaemonCLISubprocess() {
				return runDaemonCLICommandHTTPFromCobraWithLocalFiles(cmd, args)
			}
			messageID, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || messageID <= 0 {
				return fmt.Errorf("invalid message id %q", args[0])
			}
			state := invocationFromCommand(cmd)
			if state == nil || state.cfg == nil {
				return errors.New("configuration is unavailable")
			}
			s, cleanup, err := openWritableStoreAndInitForIngestInvocation(cmd.Context(), state)
			if err != nil {
				return err
			}
			defer cleanup()
			opts := messageimport.BatchOptions{AttachmentsDir: state.cfg.AttachmentsDir()}
			file := messageimport.Attachment{Path: args[1], Filename: filename, MIMEType: mimeType, ID: id}
			if err := messageimport.AttachFile(cmd.Context(), s, opts, messageID, file); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Attached %s to message %d\n", args[1], messageID)
			return nil
		},
	}
	cmd.Flags().StringVar(&filename, "filename", "", "attachment name (default: the file's name)")
	cmd.Flags().StringVar(&mimeType, "mime-type", "", "MIME type (default: from the name)")
	cmd.Flags().StringVar(&id, "id", "", "stable name for this attachment within the message (default: content hash)")
	return cmd
}

func init() {
	rootCmd.AddCommand(newAttachFileCmd())
}
