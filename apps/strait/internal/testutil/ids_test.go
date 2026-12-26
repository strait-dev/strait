package testutil

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestID(t *testing.T) {
	t.Parallel()

	t.Run("same label gives the same id", func(t *testing.T) {
		t.Parallel()
		first := ID("project-a")
		assert.Equal(t, first, ID("project-a"))
		// Pinned so a change to the derivation is visible: stored fixtures and
		// ids quoted in test failures must stay stable between runs.
		assert.Equal(t, "ca978112-ca1b-7dca-bac2-31b39a23dc4d", ID("a"))
	})

	t.Run("returns a canonical version 7 uuid", func(t *testing.T) {
		t.Parallel()
		for _, label := range []string{"", "a", "project-a", "run/with:punctuation and spaces"} {
			got := ID(label)
			parsed, err := uuid.Parse(got)
			require.NoError(t, err, "label %q", label)
			assert.Equal(t, uuid.Version(7), parsed.Version(), "label %q", label)
			assert.Equal(t, uuid.RFC4122, parsed.Variant(), "label %q", label)
			assert.Equal(t, parsed.String(), got, "label %q", label)
		}
	})

	t.Run("different labels give different ids", func(t *testing.T) {
		t.Parallel()
		const numbered = 10_000
		edge := []string{"", " ", "a", "A", "a ", "project-a", "project-b", "job-a"}
		labels := make([]string, 0, len(edge)+numbered)
		labels = append(labels, edge...)
		for i := range numbered {
			labels = append(labels, fmt.Sprintf("project-%d", i))
		}
		seen := make(map[string]string, len(labels))
		for _, label := range labels {
			id := ID(label)
			previous, duplicate := seen[id]
			require.False(t, duplicate, "labels %q and %q share id %s", previous, label, id)
			seen[id] = label
		}
	})
}
