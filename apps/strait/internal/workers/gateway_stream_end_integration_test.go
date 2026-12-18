//go:build integration

package workers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// In a gateway nobody will answer the calls of a stream that ended, and the engines that wait for them run in
// other processes. The end of the stream closes the rows, so they need not wait for the lease to run out.
func TestGatewayStreamEnd_WRK106_ClosesTheCallsThatWereSent(t *testing.T) {
	r := newDeliveryRouting(t)
	g := r.liveGateway("g1")
	w := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
	other := g.connect("w2", workerOptions{slots: 1, work: neverAnswers})
	sent := r.addressed(2, "w1", "g1", "engine-1")
	kept := r.addressed(1, "w2", "g1", "engine-1")[0]
	r.notify(GatewayChannel("g1"))
	w.waitFor(2)
	other.waitFor(1)

	w.leave()

	for _, task := range sent {
		require.Eventually(t, func() bool {
			return r.tasks(task.RunID)[0].Status == string(domain.WorkerTaskStatusFailed)
		}, 5*time.Second, 5*time.Millisecond, "the row is closed with the stream")
	}
	assert.Equal(t, "offline", r.workerRow("w1").Status)
	assert.Contains(t, []string{"assigned", "accepted"}, r.tasks(kept.RunID)[0].Status, "a call of another worker goes on")
}
