//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// SDK-089: a batch sent with a run token lands on that run's timeline, in order.
func TestIntegration_SDKEventBatch(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	q := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  q,
		Queue:  newTriggerLimitPgQueQueue(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "event batch project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	status := domain.RunStateRunning
	run := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &status})

	rec := httptest.NewRecorder()
	publicidtest.Customer(srv).ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/"+run.ID+"/events", run.ID,
		`{"events":[{"message":"one"},{"level":"warn","message":"two","data":{"n":2}},{"message":"three"}]}`))

	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.JSONEq(t, `{"accepted":3,"dropped":0}`, rec.Body.String())
	events, err := q.ListEvents(ctx, run.ID, 10, nil)
	require.NoError(t, err)
	require.Len(t, events, 3)
	assert.Equal(t, []string{"one", "two", "three"}, []string{events[0].Message, events[1].Message, events[2].Message})
	assert.Equal(t, "warn", events[1].Level)
	assert.JSONEq(t, `{"n":2}`, string(events[1].Data))
}
