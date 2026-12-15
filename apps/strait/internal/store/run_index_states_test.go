package store

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// A state that RunCalledIndexStates leaves out would drop its runs from the usage of an organization.
func TestRunCalledIndexStatesHoldsEveryState(t *testing.T) {
	t.Parallel()
	for _, state := range domain.RunStates() {
		assert.Contains(t, RunCalledIndexStates, "'"+runIndexState(state)+"'", state)
	}
}
