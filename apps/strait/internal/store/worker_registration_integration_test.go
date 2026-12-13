//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// Two streams of one worker at one gateway, or at two all processes, differ only in their registration.
func TestWorkerRowOfANewerRegistration(t *testing.T) {
	for mode, gatewayID := range map[string]string{"gateway": "gw-1", "all": ""} {
		t.Run("WRK-260 what is left of an older stream changes nothing, "+mode, func(t *testing.T) {
			ctx := context.Background()
			mustClean(t, ctx)
			q := mustStore(t)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-registration"))
			older, newer := uuid.NewString(), uuid.NewString()
			register := func(registration string) {
				require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
					ID: "w1", ProjectID: job.ProjectID, QueueName: "default", Hostname: "host", Version: "1", Status: domain.WorkerStatusActive,
					SlotsTotal: 2, GatewayID: gatewayID, RegistrationID: registration,
				}))
			}
			type row struct {
				Status  string
				Carried int
				Named   bool
			}
			stored := func() (got row) {
				require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT status, slots_carried, registration_id IS NOT NULL FROM workers WHERE id = 'w1'`).
					Scan(&got.Status, &got.Carried, &got.Named))
				return got
			}
			flush := func(registration string) {
				rows := livenessOf(job.ProjectID, "w1")
				rows[0].SlotsCarried, rows[0].Registrations = 1, []string{registration}
				written, moved, err := q.FlushWorkerLiveness(ctx, gatewayID, rows)
				require.NoError(t, err)
				assert.Len(t, written, 1, "the worker is here, so its row is not written anew and its stream is not closed")
				assert.Empty(t, moved)
			}
			end := func(registrations ...string) {
				_, err := q.EndWorkerStream(ctx, store.WorkerStreamEnd{
					WorkerID: "w1", ProjectID: job.ProjectID, GatewayID: gatewayID, Registrations: registrations,
				})
				require.NoError(t, err)
			}
			register(older)
			register(newer)
			running := domain.RunStateRunning
			run := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
			run.ExecutionMode = domain.ExecutionModeWorker
			require.NoError(t, q.CreateRun(ctx, run))
			require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
				ID: uuid.NewString(), WorkerID: "w1", RunID: run.ID, ProjectID: job.ProjectID, Status: domain.WorkerTaskStatusAssigned,
			}))

			flush(older)
			lost, err := q.RequeueOpenWorkerTasks(ctx, "w1", job.ProjectID, "gone", older)
			require.NoError(t, err)
			assert.Zero(t, lost.Tasks)
			end(older)
			assert.Equal(t, row{Status: "active", Named: true}, stored())

			flush(newer)
			assert.Equal(t, row{Status: "active", Carried: 1, Named: true}, stored())
			lost, err = q.RequeueOpenWorkerTasks(ctx, "w1", job.ProjectID, "gone", older, newer)
			require.NoError(t, err)
			assert.Equal(t, int64(1), lost.Tasks)
			end(older, newer)
			assert.Equal(t, row{Status: "offline", Carried: 1}, stored())
		})
	}
}
