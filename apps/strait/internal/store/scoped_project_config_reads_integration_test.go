//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The reads of a project's log drains, event sources, workers, API keys, notification channels and
// notification deliveries hold the project of the caller. The rows of another project are neither
// listed nor found, and a call without a project is refused.
func TestScopedProjectConfigReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()

	drain := &domain.LogDrain{
		ID: newID(), ProjectID: projectID, Name: "drain", DrainType: "http",
		EndpointURL: "https://example.com/d", AuthType: "none", LevelFilter: []string{}, Enabled: true,
	}
	require.NoError(t, q.CreateLogDrain(ctx, drain))

	source := &domain.EventSource{ProjectID: projectID, Name: "source-" + newID(), Enabled: true}
	require.NoError(t, q.CreateEventSource(ctx, source))

	workerID := "worker-" + newID()
	require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
		ID: workerID, ProjectID: projectID, QueueName: "default", Hostname: "host", Version: "1", Status: domain.WorkerStatusActive,
	}))

	require.NoError(t, q.CreateAPIKey(ctx, &domain.APIKey{
		ProjectID: projectID, Name: "key", KeyHash: newID(), KeyPrefix: "strait_abcde",
		Scopes: []string{domain.ScopeJobsRead},
	}))

	channel := &domain.NotificationChannel{
		ProjectID: projectID, ChannelType: domain.ChannelTypeWebhook, Name: "channel",
		Config: []byte(`{"url":"https://example.com/hooks"}`), Enabled: true,
	}
	require.NoError(t, q.CreateNotificationChannel(ctx, channel))
	require.NoError(t, q.CreateNotificationDelivery(ctx, &domain.NotificationDelivery{
		ChannelID: channel.ID, ProjectID: projectID, EventType: domain.NotificationEventApprovalRequested,
		Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3,
	}))

	reads := []struct {
		name string
		// count is how many rows the read returns for the scope; a row not found counts as none.
		count func(scope store.ProjectScope) (int, error)
	}{
		{"GetLogDrainScoped", func(scope store.ProjectScope) (int, error) {
			_, err := q.GetLogDrainScoped(ctx, scope, drain.ID)
			return found(err, store.ErrLogDrainNotFound)
		}},
		{"ListLogDrainsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListLogDrainsScoped(ctx, scope)
			return len(rows), err
		}},
		{"GetEventSourceScoped", func(scope store.ProjectScope) (int, error) {
			_, err := q.GetEventSourceScoped(ctx, scope, source.ID)
			return found(err, store.ErrEventSourceNotFound)
		}},
		{"GetEventSourceByNameScoped", func(scope store.ProjectScope) (int, error) {
			_, err := q.GetEventSourceByNameScoped(ctx, scope, source.Name)
			return found(err, store.ErrEventSourceNotFound)
		}},
		{"ListEventSourcesScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListEventSourcesScoped(ctx, scope)
			return len(rows), err
		}},
		{"GetWorkerScoped", func(scope store.ProjectScope) (int, error) {
			_, err := q.GetWorkerScoped(ctx, scope, workerID)
			return found(err, pgx.ErrNoRows)
		}},
		{"ListWorkersScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListWorkersScoped(ctx, scope, "", 10, 0)
			return len(rows), err
		}},
		{"ListAPIKeysByProjectScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListAPIKeysByProjectScoped(ctx, scope, 10, nil)
			return len(rows), err
		}},
		{"ListNotificationChannelsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListNotificationChannelsScoped(ctx, scope)
			return len(rows), err
		}},
		{"ListNotificationDeliveriesScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListNotificationDeliveriesScoped(ctx, scope, 10, nil)
			return len(rows), err
		}},
	}
	for _, read := range reads {
		t.Run("DB-001 the owner reads its row: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-002 another project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}
}

// found maps a read of one row to a count: the row is 1, and the not found error is 0.
func found(err, notFound error) (int, error) {
	if err == nil {
		return 1, nil
	}
	if errors.Is(err, notFound) {
		return 0, nil
	}
	return 0, err
}
