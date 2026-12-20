//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A worker that stopped connects with a new API key under its old id, in a process that dispatches itself and at
// another gateway. The worker that is connected then keeps the id from the old key.
func TestWorkerID_WRK282_AStoppedWorkerReturnsWithARotatedKey(t *testing.T) {
	const rotatedKey = "strait_rotatedTestKey0123456789abc"
	for name, gateways := range map[string][2]string{"all mode": {"", ""}, "another gateway": {"g1", "g2"}} {
		t.Run(name, func(t *testing.T) {
			r := newDeliveryRouting(t)
			require.NoError(t, r.q.CreateAPIKey(context.Background(), &domain.APIKey{
				ID: testutil.ID("rotated-" + r.projectID), ProjectID: r.projectID, Name: "rotated",
				KeyHash: hashGRPCAPIKey(rotatedKey), KeyPrefix: "strait", Scopes: []string{domain.PermissionWorkersConnect},
			}))
			first := r.liveGateway(gateways[0])
			second := first
			if gateways[1] != gateways[0] {
				second = r.liveGateway(gateways[1])
			}
			old := first.connect("w1", workerOptions{slots: 1})
			old.leave()
			require.Eventually(t, func() bool { return r.workerRow("w1").Status == "offline" }, 10*time.Second, 5*time.Millisecond)

			rotated := second.connect("w1", workerOptions{slots: 2, rawKey: rotatedKey})

			want := workerRowState{GatewayID: gateways[1], Status: "active", Leased: true, Slots: 2, Jobs: []string{}}
			assert.Equal(t, want, r.workerRow("w1"))

			first.tryStream("w1", workerOptions{slots: 1})
			rotated.requireStaysConnected(300 * time.Millisecond)
			assert.Equal(t, want, r.workerRow("w1"), "WRK-283: a connected worker keeps its id from another key")
		})
	}
}
