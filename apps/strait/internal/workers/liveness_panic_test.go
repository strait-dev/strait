package workers

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// panickingLivenessStore panics in its first flush and answers the rest.
type panickingLivenessStore struct {
	*recordingLivenessStore

	flushes atomic.Int32
}

func (p *panickingLivenessStore) FlushWorkerLiveness(ctx context.Context, gatewayID string, workers []store.WorkerLiveness) (written, moved []store.ActiveWorkerRef, err error) {
	if p.flushes.Add(1) == 1 {
		panic("flush bug")
	}
	return p.recordingLivenessStore.FlushWorkerLiveness(ctx, gatewayID, workers)
}

// The flush loop of a node runs beside its streams. A panic in one pass must not
// end the loop: the node's workers would lose their leases a lease later, and
// the panic would surface in Serve and end the process.
func TestDUR323_ALivenessPassThatPanicsDoesNotEndTheLoop(t *testing.T) {
	t.Parallel()

	rec := &recordingLivenessStore{}
	st := &panickingLivenessStore{recordingLivenessStore: rec}
	registry := NewConnectionRegistry()
	w := livenessWorker("worker-1", "reservation-1", time.Now())
	require.NoError(t, registry.Register(w))
	l := newWorkerLiveness(registry, st, nil, 30*time.Millisecond, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg conc.WaitGroup
	wg.Go(func() { l.run(ctx) })

	// Each heartbeat makes the next pass write.
	require.Eventually(t, func() bool {
		w.live.heartbeatAt.Store(time.Now().UnixNano())
		return len(rec.calls()) >= 1
	}, 5*time.Second, 2*time.Millisecond, "a pass after the panicking one still writes")

	cancel()
	assert.Nil(t, wg.WaitAndRecover(), "the panic stayed inside the pass")
	assert.GreaterOrEqual(t, st.flushes.Load(), int32(2))
}
