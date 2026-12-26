//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestAcceptEvent_DedupesPerSourceInsideTheWindow(t *testing.T) {
	ctx := t.Context()
	queries := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("proj-events")
	require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-events", Name: "events"}))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)

	source := func(name string) string {
		src := &domain.EventSource{ProjectID: projectID, Name: name, Enabled: true}
		require.NoError(t, queries.CreateEventSource(ctx, src))
		return src.ID
	}
	first, second := source("first"), source("second")
	accept := func(sourceID, key string) (domain.InboundEvent, bool) {
		event := domain.InboundEvent{SourceID: sourceID, DedupeKey: key, Payload: []byte(`{"n":1}`)}
		duplicate, err := queries.AcceptEvent(ctx, scope, &event, time.Hour)
		require.NoError(t, err)
		return event, duplicate
	}

	original, duplicate := accept(first, "k")
	require.False(t, duplicate)
	outcomes := []domain.InboundEventOutcome{{SubscriptionID: "s", Result: domain.InboundEventStarted, RunID: "r"}}
	require.NoError(t, queries.SetEventOutcomes(ctx, scope, original.ID, outcomes))

	t.Run("TRIG-067 the same key returns the stored event with its outcomes", func(t *testing.T) {
		again, duplicate := accept(first, "k")
		assert.True(t, duplicate)
		assert.Equal(t, original.ID, again.ID)
		assert.Equal(t, outcomes, again.Outcomes)
	})

	t.Run("TRIG-067 the key is scoped to its source", func(t *testing.T) {
		other, duplicate := accept(second, "k")
		assert.False(t, duplicate)
		assert.NotEqual(t, original.ID, other.ID)
	})

	t.Run("TRIG-067 an event without a key is always new", func(t *testing.T) {
		a, duplicateA := accept(first, "")
		b, duplicateB := accept(first, "")
		assert.False(t, duplicateA)
		assert.False(t, duplicateB)
		assert.NotEqual(t, a.ID, b.ID)
	})

	t.Run("TRIG-067 a key past its window names a new event and the old one is kept", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `UPDATE events SET received_at = NOW() - INTERVAL '2 hours' WHERE id = $1`, original.ID)
		require.NoError(t, err)

		next, duplicate := accept(first, "k")
		assert.False(t, duplicate)
		assert.NotEqual(t, original.ID, next.ID)
		kept, err := queries.GetInboundEvent(ctx, scope, original.ID)
		require.NoError(t, err)
		assert.Empty(t, kept.DedupeKey)
	})

	t.Run("REST-584 the key of an event without a source is the project's own", func(t *testing.T) {
		sent, duplicate := accept("", "k")
		assert.False(t, duplicate, "an event of a source has the same key")
		assert.Empty(t, sent.SourceID)
		again, duplicate := accept("", "k")
		assert.True(t, duplicate)
		assert.Equal(t, sent.ID, again.ID)

		_, err := testDB.Pool.Exec(ctx, `UPDATE events SET received_at = NOW() - INTERVAL '2 hours' WHERE id = $1`, sent.ID)
		require.NoError(t, err)
		next, duplicate := accept("", "k")
		assert.False(t, duplicate, "the window passed")
		assert.NotEqual(t, sent.ID, next.ID)

		a, _ := accept("", "")
		b, _ := accept("", "")
		assert.NotEqual(t, a.ID, b.ID, "an event without a key is always new")
		read, err := queries.GetInboundEvent(ctx, scope, a.ID)
		require.NoError(t, err)
		assert.Empty(t, read.SourceID)
	})

	t.Run("TRIG-067 another project cannot read the event", func(t *testing.T) {
		foreign, err := store.NewProjectScope(testutil.ID("proj-events-foreign"))
		require.NoError(t, err)
		_, err = queries.GetInboundEvent(ctx, foreign, original.ID)
		assert.ErrorIs(t, err, store.ErrInboundEventNotFound)
	})
}
