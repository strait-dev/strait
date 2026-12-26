package store

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

// A run id comes out of an event payload. One that does not fit a uuid column
// must be left out of the lookup, or it fails the relay's whole batch.
func TestOutboxRunIDs(t *testing.T) {
	t.Parallel()
	run := uuid.Must(uuid.NewV7()).String()

	got := outboxRunIDs([]string{"", "run-1", run, "{" + run + "}", "urn:uuid:" + run})

	assert.Equal(t, []string{run}, got)
}
