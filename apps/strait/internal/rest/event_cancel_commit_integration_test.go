//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// REST-540: the streams of a wait hear that it was canceled once it is, not when the cancel did not commit.
func TestREST540_ACancelThatDoesNotCommitIsNotPublished(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "cancel-commit")
	job := testutil.MustCreateJob(t, t.Context(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
	waiting := domain.RunStateWaiting
	run := testutil.MustCreateRun(t, t.Context(), api.admin, job, &testutil.RunOpts{Status: &waiting})
	trigger := &domain.EventTrigger{
		ID: uuid.Must(uuid.NewV7()).String(), EventKey: "cancel-commit", ProjectID: projectID,
		SourceType: domain.EventSourceJobRun, JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting,
		TimeoutSecs: 300, RequestedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute), TriggerType: domain.TriggerTypeEvent,
	}
	require.NoError(t, api.admin.CreateEventTrigger(t.Context(), trigger))
	published := 0
	api.srv.pubsub = &mockPublisher{publishFn: func(_ context.Context, channel string, _ []byte) error {
		if channel == eventTriggerChannel(trigger.ID) {
			published++
		}
		return nil
	}}
	pool := api.srv.txPool
	api.srv.txPool = idemTxPool{TxBeginner: pool, failCommit: true}

	rec := api.internal(http.MethodPost, "/v2/waits/"+trigger.ID+"/cancel", projectID, "")
	require.GreaterOrEqual(t, rec.Code, http.StatusInternalServerError, rec.Body.String())
	require.Equal(t, 1, api.count(t, `SELECT count(*) FROM run_waits WHERE id = $1 AND status = 'waiting'`, trigger.ID))
	assert.Zero(t, published, "the wait is still open")

	api.srv.txPool, published = pool, 0
	rec = api.internal(http.MethodPost, "/v2/waits/"+trigger.ID+"/cancel", projectID, "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, 1, published)
}
