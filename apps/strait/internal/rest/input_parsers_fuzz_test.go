package rest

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
