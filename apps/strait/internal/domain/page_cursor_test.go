package domain

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPageCursor(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 7, 10, 30, 0, 123456000, time.FixedZone("BRT", -3*60*60))

	t.Run("REST-125 a cursor keeps the instant and the row id", func(t *testing.T) {
		t.Parallel()
		raw := NewPageCursor(at, "0198f1a2-0000-7000-8000-000000000001").String()
		assert.Equal(t, "2026-12-07T13:30:00.123456Z~0198f1a2-0000-7000-8000-000000000001", raw)

		cursor, err := ParsePageCursor(raw)
		require.NoError(t, err)
		assert.True(t, cursor.CreatedAt.Equal(at))
		assert.Equal(t, "0198f1a2-0000-7000-8000-000000000001", cursor.ID)
	})

	t.Run("REST-122 a bare timestamp is a cursor with no row id", func(t *testing.T) {
		t.Parallel()
		cursor, err := ParsePageCursor("1970-01-01T00:00:00Z")
		require.NoError(t, err)
		assert.Empty(t, cursor.ID)
		assert.Equal(t, "1970-01-01T00:00:00Z", cursor.String())
	})

	t.Run("REST-121 a malformed cursor is refused", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{
			"", "garbage", "~id", "2026-12-07T10:30:00Z~", "2026-12-07T10:30:00Z~a\x00b",
			"2026-12-07T10:30:00Z~" + strings.Repeat("a", maxPageCursorIDLength+1),
		} {
			_, err := ParsePageCursor(raw)
			assert.ErrorIs(t, err, ErrInvalidPageCursor, "cursor %q", raw)
		}
	})
}

// FuzzParsePageCursor keeps the parser total and its output stable.
func FuzzParsePageCursor(f *testing.F) {
	f.Add("2026-12-07T13:30:00.123456Z~0198f1a2-0000-7000-8000-000000000001")
	f.Add("9999-12-31T23:59:59Z")
	f.Add("~")
	f.Fuzz(func(t *testing.T, raw string) {
		cursor, err := ParsePageCursor(raw)
		if err != nil {
			return
		}
		again, err := ParsePageCursor(cursor.String())
		if cursor.CreatedAt.UTC().Year() < 0 || cursor.CreatedAt.UTC().Year() > 9999 {
			return
		}
		require.NoError(t, err)
		assert.True(t, again.CreatedAt.Equal(cursor.CreatedAt))
		assert.Equal(t, cursor.ID, again.ID)
	})
}
