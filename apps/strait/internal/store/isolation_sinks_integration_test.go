//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The tables behind what Strait sends to a customer: the settings a project makes, and the deliveries
// the event relay writes for them.

func isolationWebhookSubscription(t *testing.T, _ context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	sub := subscribe(t, q, owner.ProjectID(), "https://example.com/"+newID())
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetWebhookSubscriptionScoped(ctx, scope, sub.ID)
			return isolationSeen(err, store.ErrWebhookSubscriptionNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListWebhookSubscriptions(ctx, scope.ProjectID())
			return slices.ContainsFunc(listed, func(s domain.WebhookSubscription) bool { return s.ID == sub.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.RotateWebhookSecret(ctx, scope, sub.ID, "taken", time.Now().Add(time.Hour))
			return isolationRefused(err, store.ErrWebhookSubscriptionNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteWebhookSubscription(ctx, scope, sub.ID), store.ErrWebhookSubscriptionNotFound)
		},
		where: `id = $1`,
		args:  []any{sub.ID},
	}
}

func isolationWebhookDelivery(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	// A dead delivery can be retried and replayed, so nothing but the project refuses either.
	// Its project is that of its subscription, because the insert takes it from the parent row.
	sub := subscribe(t, q, owner.ProjectID(), "https://example.com/"+newID())
	delivery := &domain.WebhookDelivery{SubscriptionID: sub.ID, WebhookURL: sub.WebhookURL, Status: domain.WebhookStatusDead}
	require.NoError(t, q.CreateWebhookDelivery(ctx, delivery))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetWebhookDeliveryScoped(ctx, scope, delivery.ID)
			return isolationSeen(err, store.ErrWebhookDeliveryNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListWebhookDeliveriesScoped(ctx, scope, "", 10, nil)
			return slices.ContainsFunc(listed, func(d domain.WebhookDelivery) bool { return d.ID == delivery.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.ReplayWebhookDeliveryScoped(ctx, scope, delivery.ID)
			if err := isolationRefused(err, store.ErrWebhookDeliveryNotFound); err != nil {
				return err
			}
			_, err = q.RetryWebhookDeliveryScoped(ctx, scope, delivery.ID)
			return isolationRefused(err, store.ErrWebhookDeliveryNotFound)
		},
		where: `id = $1`,
		args:  []any{delivery.ID},
	}
}

func isolationNotificationChannelRow(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) *domain.NotificationChannel {
	t.Helper()
	channel := &domain.NotificationChannel{
		ProjectID: owner.ProjectID(), ChannelType: "webhook", Name: "isolated-" + newID(), Config: []byte(`{}`), Enabled: true,
	}
	require.NoError(t, q.CreateNotificationChannel(ctx, channel))
	return channel
}

func isolationNotificationChannel(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	channel := isolationNotificationChannelRow(t, ctx, q, owner)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetNotificationChannelScoped(ctx, scope, channel.ID)
			return isolationSeen(err, store.ErrNotificationChannelNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListNotificationChannelsScoped(ctx, scope)
			return slices.ContainsFunc(listed, func(c domain.NotificationChannel) bool { return c.ID == channel.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			taken := *channel
			taken.Name = "taken"
			return isolationRefused(q.UpdateNotificationChannelScoped(ctx, scope, &taken), store.ErrNotificationChannelNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteNotificationChannelScoped(ctx, scope, channel.ID), store.ErrNotificationChannelNotFound)
		},
		where: `id = $1`,
		args:  []any{channel.ID},
	}
}

func isolationNotificationDelivery(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	delivery := &domain.NotificationDelivery{
		ChannelID: isolationNotificationChannelRow(t, ctx, q, owner).ID, ProjectID: owner.ProjectID(),
		EventType: "run.completed", Payload: []byte(`{}`), Status: "pending",
	}
	require.NoError(t, q.CreateNotificationDelivery(ctx, delivery))
	return isolationRow{
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListNotificationDeliveriesScoped(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(d domain.NotificationDelivery) bool { return d.ID == delivery.ID }), err
		},
		where: `id = $1`,
		args:  []any{delivery.ID},
	}
}

func isolationLogDrain(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	drain := &domain.LogDrain{
		ID: newID(), ProjectID: owner.ProjectID(), Name: "isolated", DrainType: "http",
		EndpointURL: "https://example.com", AuthType: "none", Enabled: true,
	}
	require.NoError(t, q.CreateLogDrain(ctx, drain))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetLogDrainScoped(ctx, scope, drain.ID)
			return isolationSeen(err, store.ErrLogDrainNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListLogDrainsScoped(ctx, scope)
			return slices.ContainsFunc(listed, func(d domain.LogDrain) bool { return d.ID == drain.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.UpdateLogDrain(ctx, drain.ID, scope.ProjectID(), map[string]any{"name": "taken"})
			return isolationRefused(err, store.ErrLogDrainNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteLogDrain(ctx, drain.ID, scope.ProjectID()), store.ErrLogDrainNotFound)
		},
		where: `id = $1`,
		args:  []any{drain.ID},
	}
}

// DB-023: row level security alone holds each project to its own rows. The application role names one
// project and asks for the rows of another by their project, as a statement with a wrong scope would. The
// tables come from the catalog, those whose project is computed from a key among them.
func TestRLSAnotherProjectReachesNoRow(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	seeds := map[string]testutil.TenantSeed{}
	for _, seed := range rlsSeeds {
		_, err := testDB.Pool.Exec(ctx, "TRUNCATE "+seed.Table+" CASCADE")
		require.NoError(t, err)
		seeds[seed.Table] = seed
	}
	owner, other := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	seedRLSProject(t, ctx, owner)

	may := func(t *testing.T, table, verb string) (granted bool) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT has_table_privilege('strait_app', $1, $2)`, table, verb).Scan(&granted))
		return granted
	}

	for _, table := range isolationProjectTables(t, ctx) {
		if _, ok := isolationNoPolicy[table]; ok {
			continue
		}
		t.Run("DB-023 "+table, func(t *testing.T) {
			seed, ok := seeds[table]
			require.True(t, ok, "the table has no row in testutil.TenantSeeds")
			ofOwner := " WHERE project_id = '" + owner + "'"
			keep, give := "project_id = project_id", "project_id = '"+other+"'"
			if table == "endpoint_health_scores" {
				// Its project is computed from its key, so the key is what a writer can change.
				keep, give = "endpoint_url = endpoint_url", "endpoint_url = replace(endpoint_url, '"+owner+"', '"+other+"')"
			}
			affected := func(t *testing.T, project, statement string) (rows int64) {
				t.Helper()
				inAppSession(t, ctx, project, false, func(tx pgx.Tx) {
					tag, err := tx.Exec(ctx, statement)
					require.NoError(t, err)
					rows = tag.RowsAffected()
				})
				return rows
			}

			assert.EqualValues(t, 1, affected(t, owner, "SELECT 1 FROM "+table+ofOwner), "the owner must see the row, or the check proves nothing")
			assert.Zero(t, affected(t, other, "SELECT 1 FROM "+table+ofOwner), "read")
			if may(t, table, "UPDATE") {
				assert.Zero(t, affected(t, other, "UPDATE "+table+" SET "+keep+ofOwner), "update")
			}
			if may(t, table, "DELETE") {
				assert.Zero(t, affected(t, other, "DELETE FROM "+table+ofOwner), "delete")
			}
			if may(t, table, "INSERT") {
				inAppSession(t, ctx, other, false, func(tx pgx.Tx) {
					_, err := tx.Exec(ctx, seed.SQL(uuid.Must(uuid.NewV7()).String()))
					assert.ErrorContains(t, err, "row-level security", "insert")
				})
			}
			// A trigger refuses to change a version of a pipeline or a workflow, before the policy could.
			if may(t, table, "UPDATE") && table != "pipeline_versions" && table != "workflow_versions" {
				inAppSession(t, ctx, owner, false, func(tx pgx.Tx) {
					_, err := tx.Exec(ctx, "UPDATE "+table+" SET "+give+ofOwner)
					assert.ErrorContains(t, err, "row-level security", "a project gives its row to another")
				})
			}
		})
	}
}
