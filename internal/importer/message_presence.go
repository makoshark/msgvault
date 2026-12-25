package importer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1" // #nosec G505 -- notmuch names messages by SHA-1; this is not a security use
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.kenn.io/msgvault/internal/store"
	"go.kenn.io/msgvault/internal/textutil"
)

// isMailStoreSourceType reports whether a source is imported from a mail store
// the owner keeps using, so mail absent from it was deleted there. One-time
// exports such as pst and google-groups are left out.
func isMailStoreSourceType(sourceType string) bool {
	switch sourceType {
	case "maildir", "mbox", "eml", "emlx", "apple-mail":
		return true
	default:
		return false
	}
}

// maxListedMessageIDBytes is notmuch's NOTMUCH_MESSAGE_ID_MAX. notmuch lists a
// message with a longer Message-ID under a hash instead.
const maxListedMessageIDBytes = 189

// notmuchHashPrefix starts the name notmuch gives a message whose Message-ID
// is missing or too long.
const notmuchHashPrefix = "notmuch-sha1-"

// ErrTooManyMissing reports a listing refused by the maxFraction limit.
var ErrTooManyMissing = errors.New("nothing changed")

// PresencePlan is what a listing changes in one source.
type PresencePlan struct {
	Source       *store.Source
	Live         int     // messages not yet marked deleted at the source
	Unverifiable int     // live messages a listing may be unable to name; never marked
	Missing      []int64 // live messages whose Message-ID is not in the listing
	Restored     []int64 // marked messages whose Message-ID is listed again
}

// MessageIDListing holds the Message-IDs a mail store still has.
type MessageIDListing struct {
	keys map[string]struct{}
	// notmuch is set when notmuch wrote the listing, so it also names messages
	// whose Message-ID is missing or too long.
	notmuch bool
}

// Len returns the number of distinct Message-IDs listed.
func (l MessageIDListing) Len() int { return len(l.keys) }

func (l MessageIDListing) has(key string) bool {
	_, ok := l.keys[key]
	return ok
}

// ReadMessageIDs reads one Message-ID per line. Surrounding angle brackets
// and a notmuch "id:" prefix are removed; blank lines are skipped.
func ReadMessageIDs(r io.Reader) (MessageIDListing, error) {
	listing := MessageIDListing{keys: make(map[string]struct{})}
	scanner := bufio.NewScanner(textutil.WithoutUTF8BOM(r))
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	for scanner.Scan() {
		id, prefixed := strings.CutPrefix(strings.TrimSpace(scanner.Text()), "id:")
		listing.notmuch = listing.notmuch || prefixed
		if key := presenceKey(id); key != "" {
			listing.keys[key] = struct{}{}
		}
	}
	return listing, scanner.Err()
}

// presenceKey drops the whitespace inside a Message-ID, because notmuch does,
// and non-ASCII characters, because the archive and notmuch write invalid
// bytes differently.
func presenceKey(id string) string {
	return strings.Map(func(r rune) rune {
		if r > unicode.MaxASCII || unicode.IsSpace(r) {
			return -1
		}
		return r
	}, normalizeMessageID(id))
}

// notmuchHash returns notmuch's name for content it lists under a hash.
func notmuchHash(content []byte) string {
	sum := sha1.Sum(content) // #nosec G401 -- see the import
	return notmuchHashPrefix + hex.EncodeToString(sum[:])
}

// listedName returns the name the listing gives a message with this
// Message-ID, or "" when that is unknown.
func (l MessageIDListing) listedName(messageID string) string {
	key := presenceKey(messageID)
	if l.has(key) {
		return key
	}
	id := strings.Join(strings.Fields(normalizeMessageID(messageID)), "")
	isASCII := !strings.ContainsFunc(id, func(r rune) bool { return r >= utf8.RuneSelf })
	switch {
	case isASCII && len(id) <= maxListedMessageIDBytes:
		return key
	case isASCII && l.notmuch:
		return notmuchHash(append([]byte(id), 0)) // notmuch hashes the terminating NUL too
	case !isASCII && 2*len(id) <= maxListedMessageIDBytes:
		return key // short enough however notmuch decodes it
	default:
		return ""
	}
}

// listedFileNames returns notmuch's names for messages without a Message-ID:
// a hash of the file, which the archive keeps unchanged for a Maildir.
func listedFileNames(ctx context.Context, st *store.Store, ids []int64) (map[int64]string, error) {
	names := make(map[int64]string, len(ids))
	for chunk := range slices.Chunk(ids, 100) {
		raws, err := st.GetMessageRawsContext(ctx, chunk)
		if err != nil {
			return nil, fmt.Errorf("read messages without a Message-ID: %w", err)
		}
		for id, raw := range raws {
			if notmuchHashesFile(raw) {
				names[id] = notmuchHash(raw)
			}
		}
	}
	return names, nil
}

// notmuchHashesFile reports whether notmuch lists raw under a hash of the file.
// It skips a file without a From, To or Subject, or in mbox form. A Message-ID
// with a value, even one the archive could not read, may be listed instead.
func notmuchHashesFile(raw []byte) bool {
	if bytes.HasPrefix(raw, []byte("From ")) {
		return false
	}
	isMail := false
	var name string
	for line := range bytes.Lines(raw) {
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			break
		}
		value := line
		if line[0] != ' ' && line[0] != '\t' {
			var field []byte
			field, value, _ = bytes.Cut(line, []byte(":"))
			name = strings.ToLower(string(bytes.TrimRight(field, " \t")))
		}
		if len(bytes.TrimSpace(value)) == 0 {
			continue
		}
		switch name {
		case "message-id":
			return false
		case "from", "to", "subject":
			isMail = true
		}
	}
	return isMail
}

// PlanMissingByMessageID compares a file-imported source with a complete
// listing of the Message-IDs it still holds. It changes nothing. It returns
// ErrTooManyMissing with the plan when more than maxFraction of the live
// messages are missing, so a truncated listing cannot mark everything.
func PlanMissingByMessageID(ctx context.Context, st *store.Store, sourceID int64, listed MessageIDListing, maxFraction float64) (PresencePlan, error) {
	var plan PresencePlan
	if math.IsNaN(maxFraction) || maxFraction <= 0 || maxFraction > 1 {
		return plan, fmt.Errorf("--max-fraction must be in (0, 1], got %g", maxFraction)
	}
	src, err := st.GetSourceByIDContext(ctx, sourceID)
	if err != nil {
		return plan, fmt.Errorf("load source %d: %w", sourceID, err)
	}
	if src == nil {
		return plan, fmt.Errorf("source %d not found", sourceID)
	}
	if !isMailStoreSourceType(src.SourceType) {
		return plan, fmt.Errorf("source %d has type %q; mark-missing supports only Maildir, mbox, EML, and Apple Mail sources", sourceID, src.SourceType)
	}
	plan.Source = src
	messages, err := st.ListSourceMessagePresence(ctx, sourceID)
	if err != nil {
		return plan, err
	}
	var fileNames map[int64]string
	if listed.notmuch && src.SourceType == "maildir" {
		var unnamed []int64
		for _, m := range messages {
			if m.RFC822MessageID == "" {
				unnamed = append(unnamed, m.ID)
			}
		}
		if fileNames, err = listedFileNames(ctx, st, unnamed); err != nil {
			return plan, err
		}
	}
	for _, m := range messages {
		name := fileNames[m.ID]
		if m.RFC822MessageID != "" {
			name = listed.listedName(m.RFC822MessageID)
		}
		inListing := listed.has(name)
		if m.DeletedAtSource {
			if inListing {
				plan.Restored = append(plan.Restored, m.ID)
			}
			continue
		}
		plan.Live++
		switch {
		case inListing:
		case name == "":
			plan.Unverifiable++
		default:
			plan.Missing = append(plan.Missing, m.ID)
		}
	}
	if float64(len(plan.Missing)) > maxFraction*float64(plan.Live) {
		return plan, fmt.Errorf("%w: %d of %d live messages are missing from the listing (more than %.1f%%); "+
			"check the listing, or raise --max-fraction", ErrTooManyMissing, len(plan.Missing), plan.Live, 100*maxFraction)
	}
	return plan, nil
}

// Apply marks the missing messages deleted at the source and clears the mark
// on the restored ones.
func (p PresencePlan) Apply(ctx context.Context, st *store.Store) error {
	if err := st.SetMessagesDeletedFromSourceByID(ctx, p.Restored, false); err != nil {
		return fmt.Errorf("clear deleted mark: %w", err)
	}
	if err := st.SetMessagesDeletedFromSourceByID(ctx, p.Missing, true); err != nil {
		return fmt.Errorf("mark missing messages deleted: %w", err)
	}
	return nil
}
