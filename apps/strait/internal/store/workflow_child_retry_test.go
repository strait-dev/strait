package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// The start of a child at a run limit is tried again 1 s after the opening, then after as long as the step has
// waited, at most 60 s, and never past the invoke's own timeout (specs/workflowwait, StartKid).
func TestWorkflowChildRetryAtDoublesFromOneSecondToAMinute(t *testing.T) {
	t.Parallel()
	opened := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	timeout := opened.Add(90 * time.Second)
	tests := []struct {
		name    string
		waited  time.Duration
		timeout *time.Time
		want    time.Duration
	}{
		{name: "first try", waited: 0, want: time.Second},
		{name: "after a second", waited: time.Second, want: time.Second},
		{name: "doubles", waited: 2 * time.Second, want: 2 * time.Second},
		{name: "grows with the wait", waited: 10 * time.Second, want: 10 * time.Second},
		{name: "at most a minute", waited: 10 * time.Minute, want: time.Minute},
		{name: "never past the timeout", waited: 80 * time.Second, timeout: &timeout, want: 10 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			now := opened.Add(tt.waited)
			assert.Equal(t, now.Add(tt.want), workflowChildRetryAt(opened, now, tt.timeout))
		})
	}
}
