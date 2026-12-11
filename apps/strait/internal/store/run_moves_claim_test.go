package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

func TestRunAlreadyMovedByClaimHolder(t *testing.T) {
	t.Parallel()
	const runID = "run-1"
	holder := WithRunClaim(context.Background(), runID, 4)
	retry := map[string]any{"attempt": 2}

	tests := []struct {
		name       string
		ctx        context.Context //nolint:containedctx // Each case of the table is a different caller context.
		current    domain.RunStateName
		to         domain.RunStateName
		fields     map[string]any
		attempt    int
		generation int64
		want       bool
	}{
		{name: "own retry repeated", ctx: holder, current: "queued", to: "queued", fields: retry, attempt: 2, generation: 5, want: true},
		{name: "own wait repeated", ctx: holder, current: "waiting", to: "waiting", attempt: 1, generation: 5, want: true},
		{name: "own final move repeated", ctx: holder, current: "completed", to: "completed", attempt: 1, generation: 4, want: true},
		{name: "R6 retry after a pause and a resume", ctx: holder, current: "queued", to: "queued", fields: retry, attempt: 1, generation: 6},
		{name: "R6 retry after a restart", ctx: holder, current: "queued", to: "queued", fields: retry, attempt: 1, generation: 5},
		{name: "final move of a newer claim", ctx: holder, current: "completed", to: "completed", attempt: 1, generation: 5},
		{name: "another state", ctx: holder, current: "canceled", to: "completed", attempt: 1, generation: 4},
		{name: "no claim", ctx: context.Background(), current: "canceled", to: "canceled", attempt: 1, generation: 9, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want,
				runAlreadyMoved(RunClaim(tt.ctx, runID), tt.current, tt.to, tt.fields, tt.attempt, tt.generation))
		})
	}
}
