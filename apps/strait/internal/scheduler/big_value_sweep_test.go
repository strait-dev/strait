package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWFL057_BigValueSweepPass(t *testing.T) {
	t.Parallel()
	errStorage := errors.New("storage is down")
	full := BigValueBatch{Due: bigValueSweepBatch, Deleted: bigValueSweepBatch}
	partly := BigValueBatch{Due: bigValueSweepBatch, Deleted: bigValueSweepBatch - 1, Failed: 1}

	for _, tc := range []struct {
		name    string
		batches []BigValueBatch
		errs    []error
		calls   int
	}{
		{name: "nothing is due", batches: []BigValueBatch{{}}, calls: 1},
		{name: "a full batch is followed by another", batches: []BigValueBatch{full, full, {Due: 3, Deleted: 3}}, calls: 3},
		{name: "one object that stays does not stop the pass", batches: []BigValueBatch{partly, {}}, errs: []error{errStorage, nil}, calls: 2},
		{
			name:    "storage that is down ends the pass",
			batches: []BigValueBatch{{Due: bigValueSweepBatch, Failed: bigValueSweepBatch}}, errs: []error{errStorage}, calls: 1,
		},
		{name: "a pass is bounded", calls: bigValueSweepBatches},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls, backlogs := 0, 0
			sweep := NewBigValueSweep(BigValueSweepConfig{
				Sweep: func(_ context.Context, limit int) (BigValueBatch, error) {
					assert.Equal(t, bigValueSweepBatch, limit)
					calls++
					if tc.batches == nil {
						return full, nil
					}
					var err error
					if tc.errs != nil {
						err = tc.errs[calls-1]
					}
					return tc.batches[calls-1], err
				},
				Backlog: func(context.Context) (int64, time.Duration, error) { backlogs++; return 0, 0, nil },
			})

			err := sweep.RunOnce(t.Context())

			if tc.errs == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errStorage)
			}
			assert.Equal(t, tc.calls, calls)
			assert.Equal(t, 1, backlogs, "the backlog is reported after every pass")
		})
	}
}
