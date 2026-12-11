package api

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL105CanonicalUUID: whatever spelling of a path id is accepted, the
// answer is the one canonical spelling of that id.
func FuzzTOOL105CanonicalUUID(f *testing.F) {
	for _, seed := range []string{
		"0198f1a2-0000-7000-8000-000000000001", "0198F1A2000070008000000000000001",
		"{0198f1a2-0000-7000-8000-000000000001}", "urn:uuid:0198f1a2-0000-7000-8000-000000000001",
		"0198-f1a2-0000-7000-8000-0000-0000-0001", "0198f1a2-0000-7000-8000-00000000000", "{", "}", "{}", "", "\x00",
		"0198f1a2-0000-7000-8000-000000000001-", "-0198f1a2000070008000000000000001",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		canonical, ok := canonicalUUID(value)
		if !ok {
			assert.Empty(t, canonical)
			return
		}
		id, err := uuid.Parse(canonical)
		require.NoError(t, err)
		require.Equal(t, id.String(), canonical)
		again, ok := canonicalUUID(canonical)
		require.True(t, ok)
		assert.Equal(t, canonical, again)
	})
}

// FuzzTOOL106OutboxCursor: a cursor the outbox list accepts names a row that
// its next page can be asked for again.
func FuzzTOOL106OutboxCursor(f *testing.F) {
	for _, seed := range []string{"2026-12-07T13:30:00.123456Z|0198f1a2", "|", "x|y", "2026-12-07T13:30:00Z|", "", " ", "0000-01-01T00:00:00+23:59|a|b"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, cursor string) {
		consumedAt, id, err := parseOutboxCursor(cursor)
		if err != nil {
			var invalid *paginationError
			require.ErrorAs(t, err, &invalid)
			return
		}
		if consumedAt == nil {
			assert.Empty(t, id)
			return
		}
		if year := consumedAt.UTC().Year(); year < 0 || year > 9999 {
			return
		}
		againAt, againID, err := parseOutboxCursor(formatOutboxCursor(*consumedAt, id))
		require.NoError(t, err)
		require.NotNil(t, againAt)
		assert.True(t, againAt.Equal(*consumedAt))
		assert.Equal(t, id, againID)
	})
}
