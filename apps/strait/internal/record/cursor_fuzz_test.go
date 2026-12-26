package record

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL108ExportCursor: an accepted cursor is a forward range of the record,
// and reads back the same from the form the export writes.
func FuzzTOOL108ExportCursor(f *testing.F) {
	for _, seed := range []string{"0-1", "5-5", "6-5", "-1-5", "0-0", "9223372036854775807-9223372036854775807", "9223372036854775808-1", "+1-+2", "1", "-", ""} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, cursor string) {
		after, until, err := parseCursor(cursor)
		if err != nil {
			require.ErrorIs(t, err, ErrInvalidCursor)
			require.Error(t, ParseCursor(cursor))
			return
		}
		require.NoError(t, ParseCursor(cursor))
		assert.GreaterOrEqual(t, after, int64(0))
		assert.LessOrEqual(t, after, until)
		assert.Positive(t, until)
		againAfter, againUntil, err := parseCursor(formatCursor(after, until))
		require.NoError(t, err)
		assert.Equal(t, after, againAfter)
		assert.Equal(t, until, againUntil)
	})
}
