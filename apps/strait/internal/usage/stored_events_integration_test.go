//go:build integration

package usage_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/usage"
)

// storeEvents inserts n events of the project in one statement, as a send by prefix does.
func storeEvents(t *testing.T, project string, n int) {
	t.Helper()
	_, err := testDB.Pool.Exec(t.Context(), `
		INSERT INTO events (project_id, event_key, any_environment, reaches_jobs)
		SELECT $1::uuid, 'order.paid', true, true FROM generate_series(1, $2)`, project, n)
	require.NoError(t, err)
}

// The events of a project are counted by the statements that store and delete them, and a project at its
// stored_events limit gets a 429 kind of refusal while one under it does not. Nothing stored is deleted to make
// room.
func TestIntegration_StoredEventsLimitRefusesNewEventsAndKeepsStoredOnes_EVT354(t *testing.T) {
	project, other := uuid.NewString(), uuid.NewString()
	svc := newService(t, `{"default":{"stored_events":3},"projects":{"`+other+`":{"stored_events":"unlimited"}}}`, nil)
	ctx := t.Context()

	storeEvents(t, project, 2)
	events, err := svc.StoredEvents(ctx, nil, project)
	require.NoError(t, err)
	assert.Equal(t, usage.StoredEvents{Stored: 2, Limit: 3, Limited: true}, events)
	require.NoError(t, svc.AdmitStoredEvents(ctx, nil, project), "under the limit an event is taken")

	storeEvents(t, project, 1)
	err = svc.AdmitStoredEvents(ctx, nil, project)
	var over *usage.OverLimitError
	require.True(t, errors.As(err, &over), "at the limit a new event is refused: %v", err)
	assert.Equal(t, string(usage.LimitStoredEvents), over.Kind)
	assert.Equal(t, int64(3), over.Limit)
	assert.Equal(t, int64(3), over.Used)
	assert.True(t, errors.Is(err, usage.ErrOverLimit))

	var kept int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE project_id = $1`, project).Scan(&kept))
	assert.Equal(t, 3, kept, "no stored event is deleted to make room")

	_, err = testDB.Pool.Exec(ctx, `
		DELETE FROM events WHERE id = (SELECT id FROM events WHERE project_id = $1 ORDER BY received_at LIMIT 1)`, project)
	require.NoError(t, err)
	require.NoError(t, svc.AdmitStoredEvents(ctx, nil, project), "a deleted event frees its room")
	events, err = svc.StoredEvents(ctx, nil, project)
	require.NoError(t, err)
	assert.Equal(t, int64(2), events.Stored)
	assert.False(t, events.Full())

	storeEvents(t, other, 5)
	require.NoError(t, svc.AdmitStoredEvents(ctx, nil, other), "a project whose limit is lifted is not refused")
	events, err = svc.StoredEvents(ctx, nil, other)
	require.NoError(t, err)
	assert.Equal(t, int64(5), events.Stored)
	assert.False(t, events.Limited)
}

// Without config the built-in limit of 1,000,000 applies.
func TestIntegration_StoredEventsHasABuiltInLimit_EVT354(t *testing.T) {
	svc := newService(t, "", nil)
	events, err := svc.StoredEvents(t.Context(), nil, uuid.NewString())
	require.NoError(t, err)
	assert.Equal(t, usage.StoredEvents{Limit: domain.DefaultStoredEvents, Limited: true}, events)
}
