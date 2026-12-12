//go:build integration

package queue_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

type benchAnalytics struct{}

func (benchAnalytics) Insert(context.Context, []any) error { return nil }
func (benchAnalytics) Healthy(context.Context) bool        { return true }

// BenchmarkTriggerToComplete takes 100 runs the whole way: enqueued, claimed, three
// heartbeats, completed one by one, then published and exported by the event relay
// with an analytics store. It reports what the database writes to the write-ahead
// log for one run and how long a completion takes. Run it against other server
// settings with STRAIT_TEST_POSTGRES_ARGS (and STRAIT_TEST_FRESH_CONTAINER=1);
// fsync is off in tests unless the variable turns it on.
func BenchmarkTriggerToComplete(b *testing.B) {
	const size = 100
	ctx := context.Background()
	l := newLifecycleBench(b, ctx, "trigger-complete", size)

	setup := store.New(testDB.Pool)
	setup.SetSecretEncryptionKey("trigger-complete-encryption-key0")
	key, err := store.DeriveAuditSigningKey("trigger-complete-secret")
	require.NoError(b, err)
	setup.SetAuditSigningKey(key)
	require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: l.job.ProjectID, OrgID: testutil.ID("trigger-complete-org"), Name: "bench"}))
	relay, err := events.NewRelay(events.Config{
		Store:     events.NewStore(setup),
		Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
		Analytics: benchAnalytics{},
		BatchSize: size*3 + 1,
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(b, err)

	var completions []time.Duration
	cycle := func() {
		runs := l.claimed(b, ctx, size)
		ids := make([]string, len(runs))
		claims := make(map[string]int64, len(runs))
		for i, run := range runs {
			ids[i] = run.ID
			claims[run.ID] = run.ClaimGeneration
		}
		claimCtx := store.WithRunClaims(ctx, claims)
		for range 3 {
			require.NoError(b, l.store.BatchUpdateHeartbeat(claimCtx, ids))
		}
		for _, run := range runs {
			started := time.Now()
			require.NoError(b, l.store.UpdateRunStatus(claimCtx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
			completions = append(completions, time.Since(started))
		}
		require.NoError(b, relay.Drain(ctx))
		require.NoError(b, relay.ExportPending(ctx))
	}

	// TRIGGER_BENCH_CHECKPOINT=cycle starts every cycle just after a checkpoint, so
	// each page a cycle writes logs a full page image: the cost of checkpoints that
	// are as close together as a cycle. Without it the pages are warm.
	checkpointEachCycle := os.Getenv("TRIGGER_BENCH_CHECKPOINT") == "cycle"

	cycle()
	_, err = testDB.Pool.Exec(ctx, "CHECKPOINT")
	require.NoError(b, err)
	completions = completions[:0]
	start := walPosition(b, ctx)
	b.ReportAllocs()
	for b.Loop() {
		if checkpointEachCycle {
			b.StopTimer()
			_, err = testDB.Pool.Exec(ctx, "CHECKPOINT")
			require.NoError(b, err)
			b.StartTimer()
		}
		cycle()
	}
	b.StopTimer()
	b.ReportMetric(float64(walPosition(b, ctx)-start)/float64(b.N*size), "wal-B/run")
	slices.Sort(completions)
	b.ReportMetric(float64(completions[len(completions)/2].Microseconds()), "complete-p50-us")
	b.ReportMetric(float64(completions[len(completions)*99/100].Microseconds()), "complete-p99-us")
}
