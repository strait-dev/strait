//go:build integration

package events_test

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkRelayPass publishes one pass of run events, half created and half
// completed, with two webhook subscriptions and one notification channel.
// lock-rt/op and lock-ms/op are what the pass does while it holds the head of the
// project's Record chain.
func BenchmarkRelayPass(b *testing.B) {
	for _, size := range []int{100, 500} {
		b.Run("events="+strconv.Itoa(size), func(b *testing.B) {
			ctx := context.Background()
			require.NoError(b, eventsDB.CleanTables(ctx))
			// CleanTables leaves the channels, and a repeated run must not add one.
			_, err := eventsDB.Pool.Exec(ctx, `TRUNCATE notification_channels CASCADE`)
			require.NoError(b, err)
			setup := benchQueries(b, store.New(eventsDB.Pool))
			project := testutil.ID("relay-bench-project")
			require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("relay-bench-org"), Name: "bench"}))
			job := testutil.MustCreateJob(b, ctx, setup, &testutil.JobOpts{ProjectID: &project})
			for _, name := range []string{"one", "two"} {
				require.NoError(b, setup.CreateWebhookSubscription(ctx, &domain.WebhookSubscription{
					ProjectID: project, WebhookURL: "https://example.com/" + name,
					EventTypes: []string{"run.completed"}, Secret: "whsec_test", Active: true,
				}))
			}
			require.NoError(b, setup.CreateNotificationChannel(ctx, &domain.NotificationChannel{
				ProjectID: project, ChannelType: "webhook", Name: "ops",
				Config: []byte(`{"url":"https://example.com/notify"}`), Enabled: true,
			}))
			runs := make([]string, size/2)
			for i := range runs {
				runs[i] = testutil.MustCreateRun(b, ctx, setup, job, nil).ID
			}

			counter := &testutil.RoundTrips{LockStatement: "FOR UPDATE OF h"}
			pool, err := eventsDB.TracedPool(ctx, counter)
			require.NoError(b, err)
			b.Cleanup(pool.Close)
			// A batch larger than the backlog makes Drain exactly one pass.
			relay, err := events.NewRelay(events.Config{
				Store:     events.NewStore(benchQueries(b, store.New(pool))),
				Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
				BatchSize: size + 1,
				Logger:    slog.New(slog.DiscardHandler),
			})
			require.NoError(b, err)

			publish := func() {
				_, err := eventsDB.Pool.Exec(ctx, `TRUNCATE event_outbox, webhook_deliveries, notification_deliveries CASCADE`)
				require.NoError(b, err)
				batch := make([]events.Event, 0, size)
				for _, run := range runs {
					for _, change := range [][2]string{{"run.created", "queued"}, {"run.state_changed", "completed"}} {
						batch = append(batch, events.Event{
							ProjectID: project, Topic: change[0], AggregateType: "run", AggregateID: run,
							Payload: map[string]any{
								"run_id": run, "job_id": job.ID, "project_id": project, "state": change[1], "attempt": 1,
							},
						})
					}
				}
				require.NoError(b, pgx.BeginFunc(ctx, eventsDB.Pool, func(tx pgx.Tx) error {
					return events.Publish(ctx, tx, batch...)
				}))
			}

			// The first pass creates the chain's head and signing key.
			publish()
			require.NoError(b, relay.Drain(ctx))
			counter.Reset()
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				publish()
				b.StartTimer()
				require.NoError(b, relay.Drain(ctx))
			}
			counter.Report(b, b.N)
			b.ReportMetric(float64(counter.Count())/float64(b.N*size), "rt/event")
		})
	}
}

func benchQueries(tb testing.TB, queries *store.Queries) *store.Queries {
	tb.Helper()
	queries.SetSecretEncryptionKey("outbox-test-encryption-key-00000")
	key, err := store.DeriveAuditSigningKey("outbox-test-secret")
	require.NoError(tb, err)
	queries.SetAuditSigningKey(key)
	return queries
}

// BenchmarkExportFinishedRuns exports 500 finished runs, each with a two line
// timeline: their run rows and their timelines.
func BenchmarkExportFinishedRuns(b *testing.B) {
	ctx := context.Background()
	require.NoError(b, eventsDB.CleanTables(ctx))
	setup := benchQueries(b, store.New(eventsDB.Pool))
	project := testutil.ID("relay-export-bench-project")
	require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("relay-export-bench-org"), Name: "bench"}))
	job := testutil.MustCreateJob(b, ctx, setup, &testutil.JobOpts{ProjectID: &project})
	for range 500 {
		run := testutil.MustCreateRun(b, ctx, setup, job, nil)
		require.NoError(b, setup.UpdateRunStatus(ctx, run.ID, run.Status, domain.RunStateRunning, nil))
		require.NoError(b, setup.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
	}
	_, err := eventsDB.Pool.Exec(ctx, `DELETE FROM event_outbox WHERE payload->>'state' IS DISTINCT FROM 'completed'`)
	require.NoError(b, err)
	_, err = eventsDB.Pool.Exec(ctx, `UPDATE event_outbox SET published_at = now()`)
	require.NoError(b, err)

	counter := &testutil.RoundTrips{}
	pool, err := eventsDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	relay, err := events.NewRelay(events.Config{
		Store:     events.NewStore(store.New(pool)),
		Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by ExportPending") },
		Analytics: discardAnalytics{},
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(b, err)

	b.ReportAllocs()
	counter.Reset()
	for b.Loop() {
		b.StopTimer()
		_, err := eventsDB.Pool.Exec(ctx, `UPDATE event_outbox SET exported_at = NULL`)
		require.NoError(b, err)
		b.StartTimer()
		require.NoError(b, relay.ExportPending(ctx))
	}
	counter.Report(b, b.N)
}

type discardAnalytics struct{}

func (discardAnalytics) Insert(context.Context, []any) error { return nil }
func (discardAnalytics) Healthy(context.Context) bool        { return true }
