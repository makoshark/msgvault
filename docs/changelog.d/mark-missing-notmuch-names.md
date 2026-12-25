### Bug fixes

- `msgvault deletion mark-missing` no longer marks mail that is still there when its Message-ID contains invalid characters. With a `notmuch search` listing, it can now also mark deleted mail whose Message-ID is missing (Maildir only) or longer than 189 bytes.
