//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A worker process stops cleanly, its key is rotated, and it starts again with the same worker id. Its stream is
// over and its row says offline, so nothing is left for the old key to protect. A worker that is still there, or
// may come back, keeps its id.
func TestRegisterWorker_WRK272_CleanDisconnectFreesTheIDForARotatedKey(t *testing.T) {
	type fixture struct {
		q      *store.Queries
		worker *domain.Worker
	}
	end := func(grace time.Duration) func(context.Context, *testing.T, fixture) {
		return func(ctx context.Context, t *testing.T, f fixture) {
			_, err := f.q.EndWorkerStream(ctx, store.WorkerStreamEnd{
				WorkerID: f.worker.ID, ProjectID: f.worker.ProjectID, GatewayID: f.worker.GatewayID,
				Registrations: []string{f.worker.RegistrationID}, Grace: grace,
			})
			require.NoError(t, err)
		}
	}
	for _, tc := range []struct {
		name         string
		gateway, new string
		before       func(context.Context, *testing.T, fixture)
		refused      bool
	}{
		{name: "WRK-282 offline, all mode", before: end(0)},
		{name: "WRK-282 offline, the same gateway", gateway: "gw-1", new: "gw-1", before: end(0)},
		{name: "WRK-282 offline, another gateway", gateway: "gw-1", new: "gw-2", before: end(0)},
		{name: "WRK-283 still connected", gateway: "gw-1", new: "gw-2", before: func(context.Context, *testing.T, fixture) {}, refused: true},
		{name: "WRK-283 in the grace of its stream", gateway: "gw-1", new: "gw-2", before: end(time.Minute), refused: true},
		{
			name: "WRK-283 offline with an open task", gateway: "gw-1", new: "gw-2", refused: true,
			before: func(ctx context.Context, t *testing.T, f fixture) {
				job := mustCreateJob(t, ctx, f.q, f.worker.ProjectID)
				run := mustCreateRun(t, ctx, f.q, job)
				require.NoError(t, f.q.CreateWorkerTask(ctx, &domain.WorkerTask{
					ID: newID(), WorkerID: f.worker.ID, RunID: run.ID, ProjectID: f.worker.ProjectID, Attempt: 1, Status: domain.WorkerTaskStatusAccepted,
				}))
				end(0)(ctx, t, f)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mustClean(t, ctx)
			f := fixture{q: mustStore(t), worker: &domain.Worker{
				ID: "pod-0", ProjectID: newID(), QueueName: "default", Status: domain.WorkerStatusActive,
				APIKeyID: newID(), GatewayID: tc.gateway, RegistrationID: newID(), StreamLease: 90 * time.Second,
			}}
			require.NoError(t, f.q.RegisterWorker(ctx, f.worker))
			tc.before(ctx, t, f)

			rotated := *f.worker
			rotated.APIKeyID, rotated.GatewayID, rotated.RegistrationID = newID(), tc.new, newID()
			err := f.q.RegisterWorker(ctx, &rotated)

			owner := rotated.APIKeyID
			if tc.refused {
				require.ErrorIs(t, err, store.ErrWorkerIDInUse)
				owner = f.worker.APIKeyID
			} else {
				require.NoError(t, err, "an offline worker holds its id against its rotated key")
			}
			var keyID string
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT api_key_id::text FROM workers WHERE project_id = $1 AND id = $2`, rotated.ProjectID, rotated.ID).Scan(&keyID))
			assert.Equal(t, owner, keyID)
		})
	}
}
