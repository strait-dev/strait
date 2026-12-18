package usage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// panickingLeaseStore panics in its first reap and ends the loop in its second.
type panickingLeaseStore struct {
	PGStore

	reaps int
	done  context.CancelFunc
}

func (s *panickingLeaseStore) reap(context.Context, DBTX, int) (int64, error) {
	s.reaps++
	if s.reaps == 1 {
		panic("a bad lease")
	}
	s.done()
	return 0, nil
}

type unusedDB struct{ DBTX }

// MODELS-B11: a pass of the lease loop that panics ends that pass, not the process.
func TestRunLeases_APanicEndsOnePass_USE212(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	leases := &panickingLeaseStore{done: cancel}
	svc, err := New(Options{Store: leases, DB: unusedDB{}, Limits: NoLimits(), Leases: LeaseOptions{Tick: time.Millisecond}})
	require.NoError(t, err)

	require.NoError(t, svc.RunLeases(ctx))
	assert.Equal(t, 2, leases.reaps)
}
