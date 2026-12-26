package store

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL107AuditDeadletterCursor: a cursor that parses survives the form the
// list writes it in.
func FuzzTOOL107AuditDeadletterCursor(f *testing.F) {
	for _, seed := range []string{"2026-12-07T13:30:00.123456Z|0198f1a2", "2026-12-07T13:30:00Z", "|", "|a", "a|", "", "0000-01-01T00:00:00+23:59|a"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, cursor string) {
		queuedAt, id, err := parseAuditDeadletterCursor(cursor)
		if err != nil {
			return
		}
		if year := queuedAt.UTC().Year(); year < 0 || year > 9999 {
			return
		}
		againAt, againID, err := parseAuditDeadletterCursor(auditDeadletterCursor(queuedAt, id))
		require.NoError(t, err)
		assert.True(t, againAt.Equal(queuedAt))
		assert.Equal(t, id, againID)
	})
}
