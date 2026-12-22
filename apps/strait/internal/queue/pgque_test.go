//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

var pgQueWorkerRefArgsBenchmarkSink struct {
	projectIDs     []string
	queueNames     []string
	environmentIDs []string
}

var pgQueReadyEmitBatchErrBenchmarkSink error

var pgQueReadyRunsBenchmarkSink []pgQueReadyRun

var pgQueSendReadyEventsErrBenchmarkSink error

var pgQueScanWorkerRoutesBenchmarkSink []domain.JobRun

var pgQueWorkerRefsBenchmarkSink []domain.WorkerQueueRef

func TestPgQueConfigNormalizedUsesMaintenanceDefaults(t *testing.T) {
	t.Parallel()

	cfg := PgQueConfig{}.normalized()

	require.Equal(t, 30*time.Second, cfg.MaintenanceInterval)
	require.Equal(t, 5*time.Minute, cfg.RotationPeriod)
}

func TestPgQueFinishBatchReservationReopensAfterAckFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ackErr := errors.New("temporary ack failure")
	ackAttempts := 0
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if !strings.Contains(sql, "pgque.ack") {
				return pgconn.CommandTag{}, nil
			}
			ackAttempts++
			if ackAttempts == 1 {
				return pgconn.CommandTag{}, ackErr
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	state := &pgQueRouteState{
		activeBatch: &pgQueActiveBatch{
			BatchID:  42,
			InFlight: 1,
		},
	}
	batch := state.activeBatch

	err := q.finishBatchReservation(ctx, state, batch, pgQueLeftovers{})
	require.Error(t, err)
	require.ErrorIs(
		t, err, ackErr)

	state.mu.Lock()
	activeBatch := state.activeBatch
	inFlight := batch.InFlight
	closing := batch.Closing
	state.mu.Unlock()
	require.Equal(t, batch,
		activeBatch)
	require.Equal(t, 0, inFlight)
	require.False(t, closing)
	require.NoError(t, q.finishBatchReservation(ctx, state,
		batch,
		pgQueLeftovers{}))

	state.mu.Lock()
	activeBatch = state.activeBatch
	state.mu.Unlock()
	require.Nil(t, activeBatch)
	require.Equal(t, 2, ackAttempts)
}

func TestPgQueFinishBatchReservationHandlesNilAndUndrainedBatches(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{
		execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			t.Fatal("nil or undrained batch must not ack")
			return pgconn.CommandTag{}, nil
		},
	}, nil, PgQueConfig{})

	require.NoError(t, q.finishBatchReservation(context.Background(), &pgQueRouteState{}, nil, pgQueLeftovers{}))

	batch := &pgQueActiveBatch{
		BatchID:  10,
		InFlight: 2,
	}
	state := &pgQueRouteState{activeBatch: batch}
	require.NoError(t, q.finishBatchReservation(context.Background(), state, batch, pgQueLeftovers{
		Ready:  []pgQueCandidate{{Message: pgQueMessage{ID: 1}}},
		Passed: []pgQueCandidate{{Message: pgQueMessage{ID: 2}}},
	}))
	require.False(t, batch.Closing)
	require.Equal(t, 1, batch.InFlight)
	require.Equal(t, []int64{1}, messageIDs(batch.Ready))
	require.Equal(t, []int64{2}, messageIDs(batch.Passed))
	require.Same(t, batch, state.activeBatch)
}

func TestPgQueBatchLifecycleIgnoresInactiveBatch(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	active := &pgQueActiveBatch{BatchID: 1, Closing: true}
	inactive := &pgQueActiveBatch{BatchID: 2, Closing: true}
	state := &pgQueRouteState{activeBatch: active}

	require.False(t, q.closeBatchIfDrained(state, inactive, pgQueLeftovers{Ready: []pgQueCandidate{{Message: pgQueMessage{ID: 9}}}}))
	q.reopenBatchAfterAckFailure(state, inactive)
	q.clearAckedBatch(state, inactive)

	require.Same(t, active, state.activeBatch)
	require.True(t, active.Closing)
	require.Empty(t, inactive.Ready)
}

func TestPgQueMaintainRunsRotationPhases(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	type execCall struct {
		sql  string
		args []any
	}
	var calls []execCall
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Contains(
				t, sql, "pgque.maint_operations()")

			return &stringRows{values: []string{"stq_a", "stq_b"}}, nil
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			calls = append(calls, execCall{sql: sql, args: args})
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	require.NoError(t, q.Maintain(ctx))
	require.Len(t,
		calls, 3)
	require.False(t, !strings.Contains(calls[0].sql, "queue_maint_rotate_step1") ||
		calls[0].
			args[0] !=
			"stq_a")
	require.False(t, !strings.Contains(calls[1].sql, "queue_maint_rotate_step1") ||
		calls[1].
			args[0] !=
			"stq_b")
	require.Contains(
		t, calls[2].
			sql, "queue_maint_rotate_step2()")
}

func TestPgQuePrepareRouteForJobWarmsFreshWorkerRoute(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var calls []string
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			return pgconn.CommandTag{}, nil
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			require.Contains(t, sql, "FROM jobs")
			return &mockRow{scanFn: func(dest ...any) error {
				require.Len(t, dest, 2)
				*dest[0].(*string) = "tx-worker"
				*dest[1].(*string) = "env-1"
				return nil
			}}
		},
	}

	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	job := &domain.Job{
		ID:            "job-1",
		ProjectID:     "project-1",
		ExecutionMode: domain.ExecutionModeWorker,
		Queue:         "tx-worker",
		EnvironmentID: "env-1",
	}
	routeKey := pgQueWorkerRouteKey(job.ProjectID, job.Queue, job.EnvironmentID)

	require.NoError(t, q.PrepareRouteForJob(ctx, job))
	require.Len(t, calls, 5)
	joined := strings.Join(calls, "\n")
	require.Contains(t, joined, "INSERT INTO strait_pgque_routes")
	require.Contains(t, joined, "pgque.create_queue")
	require.True(t, q.routeConfigured(routeKey))
}

func TestPgQueMaintainWrapsPhaseErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	operationsErr := errors.New("operations failed")
	step1Err := errors.New("step1 failed")
	rotateErr := errors.New("rotate failed")

	tests := []struct {
		name     string
		queryErr error
		execFn   func(sql string) error
		wantErr  error
	}{
		{
			name:     "operations",
			queryErr: operationsErr,
			wantErr:  operationsErr,
		},
		{
			name: "rotate step1",
			execFn: func(sql string) error {
				if strings.Contains(sql, "queue_maint_rotate_step1") {
					return step1Err
				}
				return nil
			},
			wantErr: step1Err,
		},
		{
			name: "rotate step2",
			execFn: func(sql string) error {
				if strings.Contains(sql, "queue_maint_rotate_step2()") {
					return rotateErr
				}
				return nil
			},
			wantErr: rotateErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := &mockDBTX{
				queryFn: func(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
					if tt.queryErr != nil {
						return nil, tt.queryErr
					}
					return &stringRows{values: []string{"stq_a"}}, nil
				},
				execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
					if tt.execFn == nil {
						return pgconn.CommandTag{}, nil
					}
					return pgconn.CommandTag{}, tt.execFn(sql)
				},
			}
			q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

			err := q.Maintain(ctx)
			require.ErrorIs(
				t, err, tt.wantErr)
		})
	}
}

func TestPgQueNextWorkerRouteStartRotates(t *testing.T) {
	t.Parallel()
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	got := []int{
		q.nextWorkerRouteStart(3),
		q.nextWorkerRouteStart(3),
		q.nextWorkerRouteStart(3),
		q.nextWorkerRouteStart(3),
		q.nextWorkerRouteStart(3),
	}
	want := []int{0, 1, 2, 0, 1}
	require.True(
		t, slices.Equal(got, want))
}

func TestPgQueNextWorkerRouteStartHandlesSmallRouteCounts(t *testing.T) {
	t.Parallel()
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	require.Equal(t, 0, q.nextWorkerRouteStart(0))
	require.Equal(t, 0, q.nextWorkerRouteStart(1))
	require.Equal(t, 0, q.nextWorkerRouteStart(2))
	require.Equal(t, 1, q.nextWorkerRouteStart(2))
}

func TestPgQueEnsureCachedRouteKeyOnceSpillsToSeenMap(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure", "unexpected route setup SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	routeSet := &pgQueRouteEnsureSet{}

	for i := range pgQueSmallRouteSetLimit + 1 {
		routeKey := fmt.Sprintf("route-%d", i)
		q.routeState(routeKey).configured.Store(true)
		require.NoError(t, q.ensureCachedRouteKeyOnce(ctx, routeSet, routeKey))
	}

	require.Len(t, routeSet.seen, pgQueSmallRouteSetLimit+1)
	require.Equal(t, pgQueSmallRouteSetLimit, routeSet.routeCount)

	require.NoError(t, q.ensureCachedRouteKeyOnce(ctx, routeSet, "route-8"))
	require.Len(t, routeSet.seen, pgQueSmallRouteSetLimit+1)
}

func TestPgQueRunTickerLogsTickerAndMaintenanceErrors(t *testing.T) {
	t.Parallel()
	t.Run("ticker error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tickerCalled := make(chan struct{}, 1)
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "pgque.ticker()") {
					select {
					case tickerCalled <- struct{}{}:
					default:
					}
					return &mockRow{scanFn: func(...any) error { return errors.New("ticker failed") }}
				}
				return &mockRow{}
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{
			TickInterval:        time.Millisecond,
			MaintenanceInterval: time.Hour,
		})

		done := make(chan struct{})
		go func() {
			defer close(done)
			q.RunTicker(ctx)
		}()

		select {
		case <-tickerCalled:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for ticker")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for RunTicker shutdown")
		}
	})

	t.Run("maintenance error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		maintenanceCalled := make(chan struct{}, 1)
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				if strings.Contains(sql, "pgque.maint_operations()") {
					select {
					case maintenanceCalled <- struct{}{}:
					default:
					}
					return nil, errors.New("maintenance failed")
				}
				return routeErrorRows{}, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{
			TickInterval:        time.Hour,
			MaintenanceInterval: time.Millisecond,
		})

		done := make(chan struct{})
		go func() {
			defer close(done)
			q.RunTicker(ctx)
		}()

		select {
		case <-maintenanceCalled:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for maintenance")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for RunTicker shutdown")
		}
	})
}

func TestPgQueScanWorkerRoutesRotatesAcrossManyRoutes(t *testing.T) {
	t.Parallel()
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	routes := []string{"route-a", "route-b", "route-c", "route-d"}
	var firstScan, secondScan []string

	if _, err := q.scanWorkerRoutes(routes, 1, func(routeKey string, _ int) ([]domain.JobRun, error) {
		firstScan = append(firstScan, routeKey)
		return nil, nil
	}); err != nil {
		require.Failf(t, "test failure",

			"first scanWorkerRoutes error = %v", err)
	}
	if _, err := q.scanWorkerRoutes(routes, 1, func(routeKey string, _ int) ([]domain.JobRun, error) {
		secondScan = append(secondScan, routeKey)
		return nil, nil
	}); err != nil {
		require.Failf(t, "test failure",

			"second scanWorkerRoutes error = %v", err)
	}

	if want := []string{"route-a", "route-b", "route-c", "route-d"}; !slices.Equal(firstScan, want) {
		require.Failf(t, "test failure",

			"first route scan = %v, want %v", firstScan, want)
	}
	if want := []string{"route-b", "route-c", "route-d", "route-a"}; !slices.Equal(secondScan, want) {
		require.Failf(t, "test failure",

			"second route scan = %v, want %v", secondScan, want)
	}
}

func TestPgQueScanWorkerRoutesStopsAtCapacity(t *testing.T) {
	t.Parallel()
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	routes := []string{"route-a", "route-b", "route-c"}
	var scanned []string

	claimed, err := q.scanWorkerRoutes(routes, 2, func(routeKey string, remaining int) ([]domain.JobRun, error) {
		scanned = append(scanned, routeKey)
		require.Equal(t, 2, remaining)

		return []domain.JobRun{
			{ID: "run-a"},
			{ID: "run-b"},
		}, nil
	})
	require.NoError(t, err)
	require.Len(t,
		claimed,
		2)

	if want := []string{"route-a"}; !slices.Equal(scanned, want) {
		require.Failf(t, "test failure",

			"scanned routes = %v, want %v", scanned, want)
	}
}

func TestPgQueScanWorkerRoutesSingleRouteReturnsBatch(t *testing.T) {
	t.Parallel()
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	batch := []domain.JobRun{{ID: "run-a"}, {ID: "run-b"}}
	scans := 0

	claimed, err := q.scanWorkerRoutes([]string{"route-a"}, 2, func(routeKey string, remaining int) ([]domain.JobRun, error) {
		scans++
		require.Equal(t, "route-a", routeKey)
		require.Equal(t, 2, remaining)
		return batch, nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, scans)
	require.Equal(t, batch, claimed)
}

func TestPgQueScanWorkerRoutesEmptyInputsSkipScan(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	scan := func(string, int) ([]domain.JobRun, error) {
		t.Fatal("empty route scan must not call scanner")
		return nil, nil
	}

	claimed, err := q.scanWorkerRoutes([]string{"route-a"}, 0, scan)
	require.NoError(t, err)
	require.Nil(t, claimed)

	claimed, err = q.scanWorkerRoutes(nil, 1, scan)
	require.NoError(t, err)
	require.Nil(t, claimed)
}

func TestPgQueScanWorkerRoutesReturnsPartialClaimsOnError(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	wantErr := errors.New("route failed")
	calls := 0

	claimed, err := q.scanWorkerRoutes([]string{"route-a", "route-b"}, 2, func(routeKey string, remaining int) ([]domain.JobRun, error) {
		calls++
		switch calls {
		case 1:
			require.Equal(t, "route-a", routeKey)
			require.Equal(t, 2, remaining)
			return []domain.JobRun{{ID: "run-a"}}, nil
		case 2:
			require.Equal(t, "route-b", routeKey)
			require.Equal(t, 1, remaining)
			return nil, wantErr
		default:
			t.Fatalf("unexpected scan call %d", calls)
			return nil, nil
		}
	})

	require.ErrorIs(t, err, wantErr)
	require.Equal(t, []domain.JobRun{{ID: "run-a"}}, claimed)
}

func TestPgQueDequeueReturnsNilWhenNoRunAvailable(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &noRows{}, nil
		},
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 0
				return nil
			}}
		},
	}, nil, PgQueConfig{TickInterval: time.Hour, ForcedTickGap: time.Nanosecond})
	state := q.routeState(pgQueHTTPRouteKey)
	state.configured.Store(true)

	run, err := q.Dequeue(context.Background())
	require.NoError(t, err)
	require.Nil(t, run)
}

func TestPgQueDequeuePropagatesRouteSetupError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("route setup failed")
	q := NewPgQueQueue(&mockDBTX{
		execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, wantErr
		},
	}, nil, PgQueConfig{})

	run, err := q.Dequeue(context.Background())
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, run)
}

func TestPgQueDequeueNForWorkerQueuesSkipsEmptyInputs(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			t.Fatal("empty worker dequeue input must not query routes")
			return nil, nil
		},
	}, nil, PgQueConfig{})

	runs, err := q.DequeueNForWorkerQueues(context.Background(), 0, []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "worker"},
	})
	require.NoError(t, err)
	require.Nil(t, runs)

	runs, err = q.DequeueNForWorkerQueues(context.Background(), 1, []domain.WorkerQueueRef{
		{ProjectID: "", QueueName: "worker"},
	})
	require.NoError(t, err)
	require.Nil(t, runs)
}

func TestPgQueDequeueNForWorkerQueuesPropagatesRouteLookupError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("route lookup failed")
	q := NewPgQueQueue(&mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return nil, wantErr
		},
	}, nil, PgQueConfig{})

	runs, err := q.DequeueNForWorkerQueues(context.Background(), 1, []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "worker"},
	})
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, runs)
}

func TestPgQueDequeueNZeroSkipsRouteSetup(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{
		execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			t.Fatal("zero limit dequeue must not setup route")
			return pgconn.CommandTag{}, nil
		},
	}, nil, PgQueConfig{})

	runs, err := q.DequeueN(context.Background(), 0)
	require.NoError(t, err)
	require.Nil(t, runs)

	runs, err = q.DequeueNByProject(context.Background(), 0, "project-a")
	require.NoError(t, err)
	require.Nil(t, runs)
}

type pgQueNackCall struct {
	batchID int64
	msgIDs  []int64
	reason  string
}

func pgQueNackCallFrom(t *testing.T, args []any) pgQueNackCall {
	t.Helper()
	require.Len(t, args, 4)
	batchID, ok := args[0].(int64)
	require.True(t, ok)
	msgIDs, ok := args[1].([]int64)
	require.True(t, ok)
	reason, ok := args[3].(string)
	require.True(t, ok)
	return pgQueNackCall{batchID: batchID, msgIDs: msgIDs, reason: reason}
}

func TestPgQueDequeueFromRouteInvalidBatchAcksAndReturnsEmpty(t *testing.T) {
	t.Parallel()

	var acked bool
	var nacked []pgQueNackCall
	db := &mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &noRows{}, nil
		},
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 0
				return nil
			}}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			switch {
			case strings.Contains(sql, "pgque.nack"):
				nacked = append(nacked, pgQueNackCallFrom(t, args))
			case strings.Contains(sql, "pgque.ack"):
				acked = true
			case strings.Contains(sql, "queue_force_tick"), strings.Contains(sql, "pgque.ticker"):
			default:
				t.Fatalf("unexpected exec SQL = %s", sql)
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{TickInterval: time.Hour, ForcedTickGap: time.Nanosecond})
	state := q.routeState("route-invalid")
	state.configured.Store(true)
	state.activeBatch = newPgQueActiveBatch(7, []pgQueMessage{
		{ID: 1, BatchID: 7, Payload: "not-json"},
		{ID: 2, BatchID: 7, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{}))},
	})

	runs, err := q.dequeueFromRoute(context.Background(), 1, "route-invalid", pgQueClaimFilter{})
	require.NoError(t, err)
	require.Empty(t, runs)
	require.True(t, acked)
	require.Equal(t, []pgQueNackCall{{batchID: 7, msgIDs: []int64{1, 2}, reason: "invalid ready event"}}, nacked)
	require.Nil(t, state.activeBatch)
}

func TestPgQueDequeueFromRouteNacksUnclaimableCandidates(t *testing.T) {
	t.Parallel()

	var nacked []pgQueNackCall
	var acked bool
	db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return nil, []pgQueGenerationRow{{runID: "run-1", generation: 1}, {runID: "run-2", generation: 1}}, nil
	}}
	db.mockDBTX = mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "queue_receive"):
				return &noRows{}, nil
			default:
				t.Fatalf("unexpected query SQL = %s", sql)
				return nil, nil
			}
		},
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 0
				return nil
			}}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			switch {
			case strings.Contains(sql, "pgque.nack"):
				nacked = append(nacked, pgQueNackCallFrom(t, args))
			case strings.Contains(sql, "pgque.ack"):
				acked = true
			case strings.Contains(sql, "queue_force_tick"), strings.Contains(sql, "pgque.ticker"):
			default:
				t.Fatalf("unexpected exec SQL = %s", sql)
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{TickInterval: time.Hour, ForcedTickGap: time.Nanosecond})
	state := q.routeState("route-unclaimable")
	state.configured.Store(true)
	state.activeBatch = newPgQueActiveBatch(8, []pgQueMessage{
		{ID: 1, BatchID: 8, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-1", Generation: 1}))},
		{ID: 2, BatchID: 8, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-2", Generation: 1}))},
	})

	runs, err := q.dequeueFromRoute(context.Background(), 2, "route-unclaimable", pgQueClaimFilter{})
	require.NoError(t, err)
	require.Empty(t, runs)
	require.True(t, acked)
	require.Equal(t, []pgQueNackCall{{batchID: 8, msgIDs: []int64{1, 2}, reason: "not claimable"}}, nacked,
		"one statement returns every event of the batch")
	require.Equal(t, 1, db.batches, "one claim covers the slice")
}

func TestPgQueDequeueFromRouteReturnsClaimErrorAfterReturningCandidates(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("claim failed")
	var acked bool
	db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return nil, nil, wantErr
	}}
	db.mockDBTX = mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			t.Fatalf("unexpected query SQL = %s", sql)
			return nil, nil
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.ack") {
				acked = true
				return pgconn.CommandTag{}, nil
			}
			t.Fatalf("unexpected exec SQL = %s", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	state := q.routeState("route-claim-error")
	state.configured.Store(true)
	batch := newPgQueActiveBatch(9, []pgQueMessage{
		{ID: 1, BatchID: 9, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-1", Generation: 1}))},
	})
	state.activeBatch = batch

	runs, err := q.dequeueFromRoute(context.Background(), 1, "route-claim-error", pgQueClaimFilter{})
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, runs)
	require.False(t, acked)
	require.Same(t, batch, state.activeBatch)
	require.Equal(t, []int64{1}, messageIDs(state.activeBatch.Ready))
}

func TestPgQueDequeueFromRouteReturnsFinishError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("ack failed")
	db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return nil, nil, nil
	}}
	db.mockDBTX = mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			t.Fatalf("unexpected query SQL = %s", sql)
			return nil, nil
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.ack") {
				return pgconn.CommandTag{}, wantErr
			}
			if strings.Contains(sql, "pgque.nack") {
				return pgconn.CommandTag{}, nil
			}
			t.Fatalf("unexpected exec SQL = %s", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	state := q.routeState("route-finish-error")
	state.configured.Store(true)
	state.activeBatch = newPgQueActiveBatch(10, []pgQueMessage{
		{ID: 1, BatchID: 10, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-1", Generation: 1}))},
	})

	runs, err := q.dequeueFromRoute(context.Background(), 1, "route-finish-error", pgQueClaimFilter{})
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, runs)
	require.False(t, state.activeBatch.Closing)
}

func TestPgQueDequeueFromRouteReturnsClaimedRunsWhenCandidatesRemain(t *testing.T) {
	t.Parallel()

	db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return []domain.JobRun{{ID: "run-1", JobID: "job-1", ProjectID: "project-a", Status: domain.RunStateRunning}}, []pgQueGenerationRow{{runID: "run-2", generation: 1}}, nil
	}}
	db.mockDBTX = mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			t.Fatalf("unexpected query SQL = %s", sql)
			return nil, nil
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.ack") {
				return pgconn.CommandTag{}, nil
			}
			t.Fatalf("unexpected exec SQL = %s", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	state := q.routeState("route-unclaimed-return")
	state.configured.Store(true)
	batch := newPgQueActiveBatch(11, []pgQueMessage{
		{ID: 1, BatchID: 11, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-1", Generation: 1}))},
		{ID: 2, BatchID: 11, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-2", Generation: 1}))},
	})
	state.activeBatch = batch

	runs, err := q.dequeueFromRoute(context.Background(), 2, "route-unclaimed-return", pgQueClaimFilter{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, "run-1", runs[0].ID)
	require.Same(t, batch, state.activeBatch)
	require.Empty(t, state.activeBatch.Ready)
	require.Equal(t, []int64{2}, messageIDs(state.activeBatch.Passed),
		"an event the claim could not use stays in the batch behind the others")
}

func TestPgQueDequeueFromRouteReturnsPartialClaimWhenFillStops(t *testing.T) {
	t.Parallel()

	receiveErr := errors.New("receive failed")
	db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return []domain.JobRun{{ID: "run-1", JobID: "job-1", ProjectID: "project-a", Status: domain.RunStateRunning}}, nil, nil
	}}
	db.mockDBTX = mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "queue_receive"):
				return nil, receiveErr
			default:
				t.Fatalf("unexpected query SQL = %s", sql)
				return nil, nil
			}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.ack") || strings.Contains(sql, "queue_force_tick") || strings.Contains(sql, "pgque.ticker") {
				return pgconn.CommandTag{}, nil
			}
			t.Fatalf("unexpected exec SQL = %s", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	state := q.routeState("route-partial-fill")
	state.unreadTicks = true
	state.configured.Store(true)
	state.activeBatch = newPgQueActiveBatch(12, []pgQueMessage{
		{ID: 1, BatchID: 12, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-1", Generation: 1}))},
	})

	runs, err := q.dequeueFromRoute(context.Background(), 2, "route-partial-fill", pgQueClaimFilter{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, "run-1", runs[0].ID)
}

// A claim that holds runs forces no tick, so the event it was woken for can still be waiting for one when it ends.
func TestPgQueTakeUnseen(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		tickBegan time.Duration // from the start of the claim
		want      bool
	}{
		"RUNS-418 no tick was begun since the claim began": {tickBegan: -time.Second, want: true},
		"RUNS-418 a tick was begun after it":               {tickBegan: time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
			state := newPgQueRouteState("route")
			since := time.Now()
			state.tickBegan = since.Add(tc.tickBegan)
			require.ErrorIs(t, q.receiveBatch(t.Context(), state, "route", pgQueSliceRequest{Holding: true, Since: since}), errPgQueNoMessages)
			require.Equal(t, tc.want, q.TakeUnseen())
			require.False(t, q.TakeUnseen(), "one report for each")
		})
	}
}

func TestPgQueDequeueFromRouteReturnsPartialClaimWhenEmptyBatchFinishFails(t *testing.T) {
	t.Parallel()

	ackErr := errors.New("ack failed")
	receiveCalls := 0
	ackCalls := 0
	db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return []domain.JobRun{{ID: "run-1", JobID: "job-1", ProjectID: "project-a", Status: domain.RunStateRunning}}, nil, nil
	}}
	db.mockDBTX = mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "queue_receive"):
				receiveCalls++
				return &pgQueMessageRows{values: []pgQueMessage{
					{ID: 2, BatchID: 13, Payload: "not-json"},
				}}, nil
			default:
				t.Fatalf("unexpected query SQL = %s", sql)
				return nil, nil
			}
		},
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 0
				return nil
			}}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			switch {
			case strings.Contains(sql, "pgque.ack"):
				ackCalls++
				if ackCalls == 2 {
					return pgconn.CommandTag{}, ackErr
				}
			case strings.Contains(sql, "pgque.nack"):
			case strings.Contains(sql, "queue_force_tick"), strings.Contains(sql, "pgque.ticker"):
			default:
				t.Fatalf("unexpected exec SQL = %s", sql)
			}
			return pgconn.CommandTag{}, nil
		},
	}
	// A receive window of one keeps the claim from ending the dequeue as a batch smaller than it.
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{ReceiveWindow: 1})
	state := q.routeState("route-partial-empty-finish")
	state.unreadTicks = true
	state.configured.Store(true)
	state.activeBatch = newPgQueActiveBatch(12, []pgQueMessage{
		{ID: 1, BatchID: 12, Payload: string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: "run-1", Generation: 1}))},
	})

	runs, err := q.dequeueFromRoute(context.Background(), 2, "route-partial-empty-finish", pgQueClaimFilter{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, "run-1", runs[0].ID)
	require.Equal(t, 1, receiveCalls)
	require.Equal(t, 2, ackCalls)
}

func BenchmarkPgQueScanWorkerRoutesSingleRoute(b *testing.B) {
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	routes := []string{"route-a"}
	batch := []domain.JobRun{
		{ID: "run-a"},
		{ID: "run-b"},
		{ID: "run-c"},
		{ID: "run-d"},
	}

	b.ReportAllocs()
	for b.Loop() {
		claimed, err := q.scanWorkerRoutes(routes, len(batch), func(routeKey string, remaining int) ([]domain.JobRun, error) {
			if routeKey != "route-a" || remaining != len(batch) {
				b.Fatalf("scan args = (%q, %d)", routeKey, remaining)
			}
			return batch, nil
		})
		if err != nil {
			b.Fatal(err)
		}
		pgQueScanWorkerRoutesBenchmarkSink = claimed
	}
}

func TestPgQueLogBackgroundErrorWritesWarning(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{Logger: logger})

	q.logBackgroundError(context.Background(), "ticker", "pgque ticker failed", errors.New("tick failed"))

	got := buf.String()
	require.Contains(
		t, got, "pgque ticker failed")
	require.Contains(
		t, got, "tick failed")
}

func TestPgQueLogBackgroundErrorSkipsCanceledContext(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{Logger: logger})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	q.logBackgroundError(ctx, "ticker", "pgque ticker failed", errors.New("tick failed"))
	require.Empty(t, buf.
		String())
}

func TestPgQueBackgroundOperationLabelBoundsCardinality(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		operation string
		want      string
	}{
		{name: "ticker", operation: "ticker", want: "ticker"},
		{name: "maintenance", operation: "maintenance", want: "maintenance"},
		{name: "nack", operation: "nack", want: "nack"},
		{name: "park", operation: "park", want: "park"},
		{name: "unknown", operation: "route:project-a:critical", want: "other"},
		{name: "empty", operation: "", want: "other"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want,
				pgQueBackgroundOperationLabel(tt.operation))
		})
	}
}

func TestPgQueNackReservedLogsFailure(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.nack") {
				return pgconn.CommandTag{}, errors.New("nack failed")
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{Logger: logger})

	q.nackReserved(context.Background(), 34, []int64{12}, pgQueReturnInvalid)

	got := buf.String()
	require.Contains(
		t, got, "pgque nack failed")
	require.Contains(
		t, got, "invalid ready event")
	require.Contains(
		t, got, "nack failed")
}

func TestPgQueNackReservedSkipsCanceledContext(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.nack") {
				return pgconn.CommandTag{}, errors.New("nack failed")
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{Logger: logger})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	q.nackReserved(ctx, 34, []int64{12}, pgQueReturnNotClaimable)
	require.Empty(t, buf.
		String())
}

type stringRows struct {
	values []string
	idx    int
}

func (r *stringRows) Close() {}

func (r *stringRows) Err() error { return nil }

func (r *stringRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *stringRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *stringRows) Next() bool {
	if r.idx >= len(r.values) {
		return false
	}
	r.idx++
	return true
}

func (r *stringRows) Scan(dest ...any) error {
	if len(dest) != 1 {
		return errors.New("stringRows: expected one destination")
	}
	ptr, ok := dest[0].(*string)
	if !ok {
		return errors.New("stringRows: destination is not *string")
	}
	*ptr = r.values[r.idx-1]
	return nil
}

func (r *stringRows) Values() ([]any, error) { return nil, nil }

func (r *stringRows) TypeMap() *pgtype.Map { return nil }

func (r *stringRows) RawValues() [][]byte { return nil }

func (r *stringRows) Conn() *pgx.Conn { return nil }

type pgQueMessageRows struct {
	values []pgQueMessage
	idx    int
}

func (r *pgQueMessageRows) Close() {}

func (r *pgQueMessageRows) Err() error { return nil }

func (r *pgQueMessageRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *pgQueMessageRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *pgQueMessageRows) Next() bool {
	if r.idx >= len(r.values) {
		return false
	}
	r.idx++
	return true
}

func (r *pgQueMessageRows) Scan(dest ...any) error {
	if len(dest) != 3 {
		return errors.New("pgQueMessageRows: expected three destinations")
	}
	msg := r.values[r.idx-1]
	assignments := []struct {
		dest any
		src  any
	}{
		{dest: dest[0], src: msg.ID},
		{dest: dest[1], src: msg.BatchID},
		{dest: dest[2], src: msg.Payload},
	}
	for _, assignment := range assignments {
		if err := assignPgQueMessageValue(assignment.dest, assignment.src); err != nil {
			return err
		}
	}
	return nil
}

func (r *pgQueMessageRows) Values() ([]any, error) { return nil, nil }

func (r *pgQueMessageRows) TypeMap() *pgtype.Map { return nil }

func (r *pgQueMessageRows) RawValues() [][]byte { return nil }

func (r *pgQueMessageRows) Conn() *pgx.Conn { return nil }

func assignPgQueMessageValue(dest, src any) error {
	switch ptr := dest.(type) {
	case *int64:
		value, ok := src.(int64)
		if !ok {
			return fmt.Errorf("pgQueMessageRows: source %T is not int64", src)
		}
		*ptr = value
	case *string:
		value, ok := src.(string)
		if !ok {
			return fmt.Errorf("pgQueMessageRows: source %T is not string", src)
		}
		*ptr = value
	default:
		return fmt.Errorf("pgQueMessageRows: unsupported destination %T", dest)
	}
	return nil
}

type noRows struct{}

func (r *noRows) Close() {}

func (r *noRows) Err() error { return nil }

func (r *noRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *noRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *noRows) Next() bool { return false }

func (r *noRows) Scan(...any) error { return pgx.ErrNoRows }

func (r *noRows) Values() ([]any, error) { return nil, nil }

func (r *noRows) TypeMap() *pgtype.Map { return nil }

func (r *noRows) RawValues() [][]byte { return nil }

func (r *noRows) Conn() *pgx.Conn { return nil }

func TestPgQueReceiveNextBatchReturnsSentinelForEmptyReceive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
			return &noRows{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	batch, err := q.receiveNextBatch(ctx, &pgQueRouteState{}, "stq_empty")
	require.ErrorIs(
		t, err, errPgQueNoMessages)
	require.Nil(t, batch)
}

func TestPgQueReceiveNextBatchBoundsEmptyLagCatchUp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var receiveCalls int
	var lagCalls int
	db := &mockDBTX{
		queryFn: func(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
			receiveCalls++
			return &noRows{}, nil
		},
		queryRowFn: func(_ context.Context, _ string, _ ...any) pgx.Row {
			lagCalls++
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 1
				return nil
			}}
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	batch, err := q.receiveNextBatch(ctx, &pgQueRouteState{}, "stq_empty_lag")
	require.ErrorIs(t, err, errPgQueNoMessages)
	require.Nil(t, batch)
	require.Equal(t, pgQueMaxCatchUpBatches, receiveCalls)
	require.Equal(t, pgQueMaxCatchUpBatches, lagCalls)
	require.Less(t, receiveCalls, 1024)
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestPgQueReceiveBatchKeepsAnActiveBatch(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			t.Fatal("existing active batch must not receive from pgque")
			return nil, nil
		},
	}, nil, PgQueConfig{})

	tests := []struct {
		name  string
		batch *pgQueActiveBatch
	}{
		{
			name:  "messages",
			batch: &pgQueActiveBatch{Ready: []pgQueCandidate{{Message: pgQueMessage{ID: 1}}}},
		},
		{
			name:  "in flight",
			batch: &pgQueActiveBatch{InFlight: 1},
		},
		{
			name:  "closing",
			batch: &pgQueActiveBatch{Closing: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := newPgQueRouteState("stq_active")
			state.activeBatch = tt.batch

			require.NoError(t, q.receiveBatch(context.Background(), state, "stq_active", pgQueSliceRequest{}))
			require.Same(t, tt.batch, state.activeBatch)
		})
	}
}

func TestPgQueReceiveNextBatchPropagatesReceiveAndLagErrors(t *testing.T) {
	t.Parallel()

	t.Run("receive error", func(t *testing.T) {
		t.Parallel()

		wantErr := errors.New("receive failed")
		q := NewPgQueQueue(&mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return nil, wantErr
			},
		}, nil, PgQueConfig{})

		batch, err := q.receiveNextBatch(context.Background(), &pgQueRouteState{}, "stq_receive_error")
		require.ErrorContains(t, err, "pgque receive")
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, batch)
	})

	t.Run("consumer lag error", func(t *testing.T) {
		t.Parallel()

		wantErr := errors.New("lag failed")
		q := NewPgQueQueue(&mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &noRows{}, nil
			},
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return wantErr
				}}
			},
		}, nil, PgQueConfig{})

		batch, err := q.receiveNextBatch(context.Background(), &pgQueRouteState{}, "stq_lag_error")
		require.ErrorContains(t, err, "pgque consumer lag")
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, batch)
	})
}

func TestPgQueReceiveBatchStoresReceivedBatch(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &pgQueMessageRows{values: []pgQueMessage{
				{ID: 11, BatchID: 7, Payload: "{}"},
				{ID: 12, BatchID: 7, Payload: "{}"},
			}}, nil
		},
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 3
				return nil
			}}
		},
	}, nil, PgQueConfig{})
	state := newPgQueRouteState("stq_ready")

	require.NoError(t, q.receiveBatch(context.Background(), state, "stq_ready", pgQueSliceRequest{}))
	batch := state.activeBatch
	require.NotNil(t, batch)
	require.EqualValues(t, 7, batch.BatchID)
	require.Equal(t, []int64{11, 12}, batch.Invalid)
}

func TestPgQueReserveFromActiveBatchReturnsClosingAndDrainedBatches(t *testing.T) {
	t.Parallel()

	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})

	closingState := &pgQueRouteState{activeBatch: &pgQueActiveBatch{Closing: true}}
	reservation, err := q.reserveFromActiveBatch(context.Background(), closingState, "stq_closing", pgQueSliceRequest{Size: 1})
	require.NoError(t, err)
	require.Nil(t, reservation.Batch)

	drainedBatch := &pgQueActiveBatch{}
	drainedState := &pgQueRouteState{activeBatch: drainedBatch}
	reservation, err = q.reserveFromActiveBatch(context.Background(), drainedState, "stq_drained", pgQueSliceRequest{Size: 1})
	require.NoError(t, err)
	require.Same(t, drainedBatch, reservation.Batch)
	require.Empty(t, reservation.Candidates)
	require.Empty(t, reservation.Invalid)
}

func TestPgQueReserveFromActiveBatchHandlesReceiveMissAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("empty receive", func(t *testing.T) {
		t.Parallel()

		q := NewPgQueQueue(&mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &noRows{}, nil
			},
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(dest ...any) error {
					lag, ok := dest[0].(*int64)
					require.True(t, ok)
					*lag = 0
					return nil
				}}
			},
		}, nil, PgQueConfig{})

		reservation, err := q.reserveFromActiveBatch(context.Background(), newPgQueRouteState("stq_empty"), "stq_empty", pgQueSliceRequest{Size: 1})
		require.NoError(t, err)
		require.Nil(t, reservation.Batch)
	})

	t.Run("receive error", func(t *testing.T) {
		t.Parallel()

		wantErr := errors.New("receive failed")
		q := NewPgQueQueue(&mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return nil, wantErr
			},
		}, nil, PgQueConfig{})

		reservation, err := q.reserveFromActiveBatch(context.Background(), newPgQueRouteState("stq_error"), "stq_error", pgQueSliceRequest{Size: 1})
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, reservation.Batch)
	})
}

func TestPgQueReserveFromActiveBatchHandsOverASmallBatchWhole(t *testing.T) {
	t.Parallel()

	event := func(runID string) string {
		return string(marshalPgQueReadyEvent(pgQueReadyEvent{RunID: runID, Generation: 1, Priority: 1}))
	}
	batch := newPgQueActiveBatch(50, []pgQueMessage{
		{ID: 1, BatchID: 50, Payload: "not json"},
		{ID: 2, BatchID: 50, Payload: event("run-a")},
		{ID: 3, BatchID: 50, Payload: event("run-b")},
		{ID: 4, BatchID: 50, Payload: event("")},
		{ID: 5, BatchID: 50, Payload: event("run-c")},
	})
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	state := &pgQueRouteState{activeBatch: batch}

	reservation, err := q.reserveFromActiveBatch(context.Background(), state, "stq_ready", pgQueSliceRequest{Size: 3})

	require.NoError(t, err)
	require.Same(t, batch, reservation.Batch)
	require.Equal(t, []int64{1, 4}, reservation.Invalid)
	require.Equal(t, []string{"run-a", "run-b", "run-c"}, []string{
		reservation.Candidates[0].Event.RunID,
		reservation.Candidates[1].Event.RunID,
		reservation.Candidates[2].Event.RunID,
	})
	require.Len(t, reservation.Candidates, 3)
	require.Equal(t, 1, batch.InFlight)
	require.Empty(t, batch.Ready)
	require.Empty(t, batch.Invalid)
	require.False(t, reservation.More)
}

func TestMarshalPgQueReadyEventEscapesFields(t *testing.T) {
	t.Parallel()
	want := pgQueReadyEvent{
		RunID:      "run-\"\\\n\u2603",
		RouteKey:   "project:env:worker:<queue>&",
		Generation: 42,
		Priority:   -3,
	}

	payload := marshalPgQueReadyEvent(want)

	var got pgQueReadyEvent
	require.NoError(t, json.Unmarshal(payload, &got))
	require.Equal(t, want, got)
}

func TestMarshalPgQueReadyEventEscapesControlCharacters(t *testing.T) {
	t.Parallel()
	want := pgQueReadyEvent{
		RunID:      "run-\b\f\r\t\x01\x1f",
		RouteKey:   "route-\b\f\r\t\x02\x1e",
		Generation: 7,
		Priority:   4,
	}

	payload := marshalPgQueReadyEventText(want)

	require.Contains(t, payload, `\b`)
	require.Contains(t, payload, `\f`)
	require.Contains(t, payload, `\r`)
	require.Contains(t, payload, `\t`)
	require.Contains(t, payload, `\u0001`)
	require.Contains(t, payload, `\u001f`)
	require.Contains(t, payload, `\u0002`)
	require.Contains(t, payload, `\u001e`)

	var got pgQueReadyEvent
	require.NoError(t, json.Unmarshal([]byte(payload), &got))
	require.Equal(t, want, got)
}

func BenchmarkPgQueClaimFilterWorkerRefArgs(b *testing.B) {
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "staging"},
		{ProjectID: "project-b", QueueName: "default"},
		{ProjectID: "project-c", QueueName: "bulk", EnvironmentID: "production"},
	}
	filter := pgQueClaimFilter{
		WorkerRefs:    refs,
		workerRefArgs: workerQueueRefArgs(refs),
	}

	for b.Loop() {
		args := filter.workerArgs()
		pgQueWorkerRefArgsBenchmarkSink.projectIDs = args.ProjectIDs
		pgQueWorkerRefArgsBenchmarkSink.queueNames = args.QueueNames
		pgQueWorkerRefArgsBenchmarkSink.environmentIDs = args.EnvironmentIDs
	}
}

func BenchmarkWorkerQueueRefArgsSingle(b *testing.B) {
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
	}

	b.ReportAllocs()
	for b.Loop() {
		args := workerQueueRefArgs(refs)
		pgQueWorkerRefArgsBenchmarkSink.projectIDs = args.ProjectIDs
		pgQueWorkerRefArgsBenchmarkSink.queueNames = args.QueueNames
		pgQueWorkerRefArgsBenchmarkSink.environmentIDs = args.EnvironmentIDs
	}
}

func BenchmarkWorkerQueueRefArgsSmall(b *testing.B) {
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
		{ProjectID: "project-b", QueueName: "bulk", EnvironmentID: "staging"},
	}

	b.ReportAllocs()
	for b.Loop() {
		args := workerQueueRefArgs(refs)
		pgQueWorkerRefArgsBenchmarkSink.projectIDs = args.ProjectIDs
		pgQueWorkerRefArgsBenchmarkSink.queueNames = args.QueueNames
		pgQueWorkerRefArgsBenchmarkSink.environmentIDs = args.EnvironmentIDs
	}
}

func BenchmarkWorkerQueueRefArgsNormalized(b *testing.B) {
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "staging"},
		{ProjectID: "project-b", QueueName: "default"},
		{ProjectID: "project-c", QueueName: "bulk", EnvironmentID: "production"},
	}

	for b.Loop() {
		args := workerQueueRefArgsFromNormalized(refs)
		pgQueWorkerRefArgsBenchmarkSink.projectIDs = args.ProjectIDs
		pgQueWorkerRefArgsBenchmarkSink.queueNames = args.QueueNames
		pgQueWorkerRefArgsBenchmarkSink.environmentIDs = args.EnvironmentIDs
	}
}

func BenchmarkNormalizePgQueWorkerQueueRefsSingle(b *testing.B) {
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
	}

	b.ReportAllocs()
	for b.Loop() {
		pgQueWorkerRefsBenchmarkSink = normalizePgQueWorkerQueueRefs(refs)
	}
}

func BenchmarkNormalizePgQueWorkerQueueRefsSmall(b *testing.B) {
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
		{ProjectID: "project-b", QueueName: "bulk", EnvironmentID: "staging"},
	}

	b.ReportAllocs()
	for b.Loop() {
		pgQueWorkerRefsBenchmarkSink = normalizePgQueWorkerQueueRefs(refs)
	}
}

func TestWorkerQueueRefArgsFromNormalized(t *testing.T) {
	t.Parallel()
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "default"},
		{ProjectID: "project-a", QueueName: "critical", EnvironmentID: "production"},
		{ProjectID: "project-b", QueueName: "bulk", EnvironmentID: "staging"},
	}

	args := workerQueueRefArgsFromNormalized(refs)
	require.True(
		t, slices.Equal(args.ProjectIDs,
			[]string{
				"project-a",
				"project-a",
				"project-b",
			}))
	require.True(
		t, slices.Equal(args.QueueNames,
			[]string{
				"default",
				"critical",
				"bulk",
			}))
	require.True(
		t, slices.Equal(args.EnvironmentIDs,
			[]string{
				"",
				"production",
				"staging",
			}))
}

func TestPgQueClaimFilterWorkerArgsUsesPrecomputedArgs(t *testing.T) {
	t.Parallel()
	refs := []domain.WorkerQueueRef{
		{ProjectID: "project-a", QueueName: "default"},
	}
	args := pgQueWorkerRefArgs{
		ProjectIDs:     []string{"precomputed-project"},
		QueueNames:     []string{"precomputed-queue"},
		EnvironmentIDs: []string{"precomputed-env"},
	}
	filter := pgQueClaimFilter{
		WorkerRefs:    refs,
		workerRefArgs: args,
	}

	got := filter.workerArgs()
	require.True(
		t, slices.Equal(got.ProjectIDs,
			args.ProjectIDs,
		))
	require.True(
		t, slices.Equal(got.QueueNames,
			args.QueueNames,
		))
	require.True(
		t, slices.Equal(got.EnvironmentIDs,
			args.
				EnvironmentIDs,
		))
}

func TestPgQueEnsureRouteConfiguresRotationPeriod(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var rotationPeriod string
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "pgque.set_queue_config") && len(args) == 3 && args[1] == "rotation_period" {
				arg, ok := args[1].(string)
				require.True(
					t, ok)
				require.Equal(t, "rotation_period",
					arg)

				value, ok := args[2].(string)
				require.True(
					t, ok)

				rotationPeriod = value
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{RotationPeriod: 90 * time.Second})
	require.NoError(t, q.ensureRoute(ctx, db,
		"http", "stq_test",
	))
	require.Equal(t, "90000000 microseconds",

		rotationPeriod,
	)
}

func TestPgQueSendReadyEventsFetchesGenerationsSetBased(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var queryCalls int
	var queryRowCalls int
	var sendBatchCalls int
	var recordCalls int
	var gotRunIDs []string
	var sentPayloads []string

	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
			queryCalls++
			require.False(t, !strings.Contains(sql, "ready_generation") ||
				!strings.Contains(sql,
					"ANY($1::uuid[])",
				),
			)
			require.Len(t,
				args, 1)

			runIDs, ok := args[0].([]string)
			require.True(
				t, ok)

			gotRunIDs = append([]string(nil), runIDs...)
			return &pgQueGenerationRows{
				values: []pgQueGenerationRow{
					{runID: "run-a", generation: 11},
					{runID: "run-b", generation: 12},
				},
			}, nil
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			queryRowCalls++
			require.Failf(t, "test failure",

				"unexpected per-run QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "strait_pgque_ready_events") {
				recordCalls++
				require.Len(t,
					args, 2)

				runIDs, ok := args[0].([]string)
				require.True(
					t, ok)

				generations, ok := args[1].([]int64)
				require.True(
					t, ok)
				require.True(
					t, slices.Equal(runIDs, []string{
						"run-a",
						"run-b",
					},
					))
				require.True(
					t, slices.Equal(generations,
						[]int64{
							11,
							12,
						}))

				return pgconn.CommandTag{}, nil
			}
			require.Contains(
				t, sql, "pgque.send_batch")

			sendBatchCalls++
			require.Len(t,
				args, 3)

			eventType, ok := args[1].(string)
			require.False(t, !ok ||
				eventType != pgQueReadyEventType,
			)

			payloads, ok := args[2].([]string)
			require.True(
				t, ok)

			sentPayloads = append([]string(nil), payloads...)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueHTTPRouteKey).configured.Store(true)

	runs := []*domain.JobRun{
		{ID: "run-a", Status: domain.RunStateQueued, Priority: 9},
		{ID: "run-delayed", Status: domain.RunStateScheduled, Priority: 8},
		{ID: "run-b", Status: domain.RunStateQueued, Priority: 7},
	}
	require.NoError(t, q.sendReadyEvents(ctx,
		db, runs),
	)
	require.Equal(t, 1, queryCalls)
	require.Equal(t, 0, queryRowCalls)
	require.Equal(t, 1, sendBatchCalls)
	require.Equal(t, 1, recordCalls)
	require.True(
		t, slices.Equal(gotRunIDs, []string{
			"run-a",
			"run-b",
		}))
	require.Len(t,
		sentPayloads,
		2)

	assertPgQueReadyEvent(t, sentPayloads[0], pgQueReadyEvent{
		RunID:      "run-a",
		RouteKey:   pgQueHTTPRouteKey,
		Generation: 11,
		Priority:   9,
	})
	assertPgQueReadyEvent(t, sentPayloads[1], pgQueReadyEvent{
		RunID:      "run-b",
		RouteKey:   pgQueHTTPRouteKey,
		Generation: 12,
		Priority:   7,
	})
}

func TestPgQueSendFreshReadyEventsUsesInitialGenerationWithoutLookup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var queryCalls int
	var queryRowCalls int
	var sendBatchCalls int
	var recordCalls int
	var sentPayloads []string

	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			queryCalls++
			require.Failf(t, "test failure", "unexpected Query SQL = %q", sql)
			return nil, nil
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			queryRowCalls++
			require.Failf(t, "test failure", "unexpected QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "strait_pgque_ready_events") {
				recordCalls++
				require.Len(t, args, 2)

				runIDs, ok := args[0].([]string)
				require.True(t, ok)
				generations, ok := args[1].([]int64)
				require.True(t, ok)
				require.True(t, slices.Equal(runIDs, []string{"run-a", "run-b"}))
				require.True(t, slices.Equal(generations, []int64{pgQueInitialReadyGeneration, pgQueInitialReadyGeneration}))

				return pgconn.CommandTag{}, nil
			}
			require.Contains(t, sql, "pgque.send_batch")
			sendBatchCalls++
			payloads, ok := args[2].([]string)
			require.True(t, ok)
			sentPayloads = append([]string(nil), payloads...)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueHTTPRouteKey).configured.Store(true)

	runs := []*domain.JobRun{
		{ID: "run-a", Status: domain.RunStateQueued, Priority: 9},
		{ID: "run-delayed", Status: domain.RunStateScheduled, Priority: 8},
		{ID: "run-b", Status: domain.RunStateQueued, Priority: 7},
	}
	require.NoError(t, q.sendFreshReadyEvents(ctx, db, runs))
	require.Equal(t, 0, queryCalls)
	require.Equal(t, 0, queryRowCalls)
	require.Equal(t, 1, sendBatchCalls)
	require.Equal(t, 1, recordCalls)
	require.Len(t, sentPayloads, 2)

	assertPgQueReadyEvent(t, sentPayloads[0], pgQueReadyEvent{
		RunID:      "run-a",
		RouteKey:   pgQueHTTPRouteKey,
		Generation: pgQueInitialReadyGeneration,
		Priority:   9,
	})
	assertPgQueReadyEvent(t, sentPayloads[1], pgQueReadyEvent{
		RunID:      "run-b",
		RouteKey:   pgQueHTTPRouteKey,
		Generation: pgQueInitialReadyGeneration,
		Priority:   7,
	})
}

func TestPgQueSendReadyEventWrapsRouteSetupError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	wantErr := errors.New("create queue failed")
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Contains(t, sql, "strait_pgque_routes")
			return pgconn.CommandTag{}, wantErr
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			require.Failf(t, "test failure", "unexpected QueryRow SQL = %q", sql)
			return &mockRow{}
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	err := q.sendReadyEvent(ctx, db, &domain.JobRun{ID: "run-a", Status: domain.RunStateQueued})

	require.ErrorIs(t, err, wantErr)
}

func TestPgQueSendFreshReadyEventWrapsRouteLookupSetupSendAndRecordErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("route lookup error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("lookup failed")
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				require.Contains(t, sql, "FROM jobs")
				return &mockRow{scanFn: func(...any) error { return wantErr }}
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		err := q.sendFreshReadyEvent(ctx, db, &domain.JobRun{
			ID:            "run-a",
			JobID:         "job-a",
			ProjectID:     "project-a",
			Status:        domain.RunStateQueued,
			ExecutionMode: domain.ExecutionModeWorker,
		})

		require.ErrorContains(t, err, "pgque worker route lookup")
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("route setup error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("create queue failed")
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "strait_pgque_routes")
				return pgconn.CommandTag{}, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		err := q.sendFreshReadyEvent(ctx, db, &domain.JobRun{ID: "run-a", Status: domain.RunStateQueued})

		require.ErrorIs(t, err, wantErr)
	})

	t.Run("send error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("send failed")
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "pgque.send")
				return pgconn.CommandTag{}, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		err := q.sendFreshReadyEvent(ctx, db, &domain.JobRun{ID: "run-a", Status: domain.RunStateQueued})

		require.ErrorContains(t, err, "pgque send ready event")
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("record error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("record failed")
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "strait_pgque_ready_events") {
					return pgconn.CommandTag{}, wantErr
				}
				require.Contains(t, sql, "pgque.send")
				return pgconn.CommandTag{}, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		err := q.sendFreshReadyEvent(ctx, db, &domain.JobRun{ID: "run-a", Status: domain.RunStateQueued})

		require.ErrorContains(t, err, "pgque record ready emits")
		require.ErrorIs(t, err, wantErr)
	})
}

func TestPgQueSendReadyPayloadBatchWrapsRouteSetupAndSendErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("route setup error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("create queue failed")
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "strait_pgque_routes")
				return pgconn.CommandTag{}, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		err := q.sendReadyPayloadBatch(ctx, db, pgQueHTTPRouteKey, []string{"{}"})

		require.ErrorIs(t, err, wantErr)
	})

	t.Run("send batch error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("send batch failed")
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "pgque.send_batch")
				return pgconn.CommandTag{}, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		err := q.sendReadyPayloadBatch(ctx, db, pgQueHTTPRouteKey, []string{"{}"})

		require.ErrorContains(t, err, "pgque send ready event batch")
		require.ErrorIs(t, err, wantErr)
	})
}

func TestPgQueSendReadyEventsFetchesWorkerRoutesSetBased(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var jobRouteQueries int
	var generationQueries int
	var queryRowCalls int
	var recordCalls int
	gotJobIDs := []string{}
	sentEvents := map[string]pgQueReadyEvent{}

	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "FROM jobs"):
				jobRouteQueries++
				if len(args) != 1 {
					require.Failf(t, "test failure",

						"worker route args = %+v, want job ids", args)
				}
				jobIDs, ok := args[0].([]string)
				if !ok {
					require.Failf(t, "test failure",

						"worker route arg type = %T, want []string", args[0])
				}
				gotJobIDs = append([]string(nil), jobIDs...)
				return &pgQueWorkerJobRouteRows{
					values: []pgQueWorkerJobRouteRow{
						{jobID: "job-a", queueName: "default", environmentID: "prod"},
						{jobID: "job-b", queueName: "bulk"},
					},
				}, nil
			case strings.Contains(sql, "SELECT id, ready_generation"):
				generationQueries++
				return &pgQueGenerationRows{
					values: []pgQueGenerationRow{
						{runID: "run-a", generation: 11},
						{runID: "run-b", generation: 12},
						{runID: "run-c", generation: 13},
					},
				}, nil
			default:
				require.Failf(t, "test failure", "unexpected Query SQL = %q", sql)
				return nil, nil
			}
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			queryRowCalls++
			require.Failf(t, "test failure",

				"unexpected per-run QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "strait_pgque_ready_events") {
				recordCalls++
				return pgconn.CommandTag{}, nil
			}
			require.Contains(
				t, sql, "pgque.send_batch")

			payloads, ok := args[2].([]string)
			require.True(
				t, ok)

			for _, payload := range payloads {
				var event pgQueReadyEvent
				require.NoError(t, json.
					Unmarshal([]byte(
						payload),
						&event))

				sentEvents[event.RunID] = event
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueWorkerRouteKey("project-a", "default", "prod")).configured.Store(true)
	q.routeState(pgQueWorkerRouteKey("project-a", "critical", "prod")).configured.Store(true)
	q.routeState(pgQueWorkerRouteKey("project-b", "bulk", "")).configured.Store(true)

	runs := []*domain.JobRun{
		{ID: "run-a", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, Priority: 9, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-b", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, Priority: 8, ExecutionMode: domain.ExecutionModeWorker, QueueName: "critical"},
		{ID: "run-c", JobID: "job-b", ProjectID: "project-b", Status: domain.RunStateQueued, Priority: 7, ExecutionMode: domain.ExecutionModeWorker},
	}
	require.NoError(t, q.sendReadyEvents(ctx,
		db, runs),
	)
	require.Equal(t, 1, jobRouteQueries)
	require.True(
		t, slices.Equal(gotJobIDs, []string{
			"job-a",
			"job-b",
		}))
	require.Equal(t, 1, generationQueries)
	require.Equal(t, 0, queryRowCalls)
	require.Equal(t, 1, recordCalls)
	require.Len(t,
		sentEvents,
		3)

	wantEvents := map[string]pgQueReadyEvent{
		"run-a": {RunID: "run-a", RouteKey: pgQueWorkerRouteKey("project-a", "default", "prod"), Generation: 11, Priority: 9},
		"run-b": {RunID: "run-b", RouteKey: pgQueWorkerRouteKey("project-a", "critical", "prod"), Generation: 12, Priority: 8},
		"run-c": {RunID: "run-c", RouteKey: pgQueWorkerRouteKey("project-b", "bulk", ""), Generation: 13, Priority: 7},
	}
	for runID, want := range wantEvents {
		require.Equal(t, want, sentEvents[runID])
	}
}

func BenchmarkPgQueSendReadyEventsHTTPBatch(b *testing.B) {
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			if !strings.Contains(sql, "SELECT id, ready_generation") {
				b.Fatalf("unexpected Query SQL = %q", sql)
			}
			return &pgQueGenerationRows{
				values: []pgQueGenerationRow{
					{runID: "run-a", generation: 11},
					{runID: "run-b", generation: 12},
					{runID: "run-c", generation: 13},
					{runID: "run-d", generation: 14},
				},
			}, nil
		},
		execFn: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, nil, PgQueConfig{})
	q.routeState(pgQueHTTPRouteKey).configured.Store(true)
	runs := []*domain.JobRun{
		{ID: "run-a", Status: domain.RunStateQueued, Priority: 9},
		{ID: "run-b", Status: domain.RunStateQueued, Priority: 8},
		{ID: "run-c", Status: domain.RunStateQueued, Priority: 7},
		{ID: "run-d", Status: domain.RunStateQueued, Priority: 6},
	}

	b.ReportAllocs()
	for b.Loop() {
		pgQueSendReadyEventsErrBenchmarkSink = q.sendReadyEvents(ctx, db, runs)
	}
}

func TestPgQueEnsureRunRoutesCachedFetchesWorkerRoutesSetBased(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var jobRouteQueries int
	var queryRowCalls int
	gotJobIDs := []string{}
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
			require.Contains(
				t, sql, "FROM jobs")

			jobRouteQueries++
			require.Len(t,
				args, 1)

			jobIDs, ok := args[0].([]string)
			require.True(
				t, ok)

			gotJobIDs = append([]string(nil), jobIDs...)
			return &pgQueWorkerJobRouteRows{
				values: []pgQueWorkerJobRouteRow{
					{jobID: "job-a", queueName: "default", environmentID: "prod"},
					{jobID: "job-b", queueName: "bulk"},
				},
			}, nil
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			queryRowCalls++
			require.Failf(t, "test failure",

				"unexpected per-run QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure",

				"unexpected route setup Exec SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueWorkerRouteKey("project-a", "default", "prod")).configured.Store(true)
	q.routeState(pgQueWorkerRouteKey("project-a", "critical", "prod")).configured.Store(true)
	q.routeState(pgQueWorkerRouteKey("project-b", "bulk", "")).configured.Store(true)

	runs := []*domain.JobRun{
		{ID: "run-a", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-delayed", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateScheduled, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-b", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker, QueueName: "critical"},
		{ID: "run-c", JobID: "job-b", ProjectID: "project-b", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
	}
	require.NoError(t, q.ensureRunRoutesCached(ctx, runs))
	require.Equal(t, 1, jobRouteQueries)
	require.True(
		t, slices.Equal(gotJobIDs, []string{
			"job-a",
			"job-b",
		}))
	require.Equal(t, 0, queryRowCalls)
}

func TestPgQueEnsureRunRoutesCachedFailsWhenWorkerJobMissing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Contains(
				t, sql, "FROM jobs")

			return &pgQueWorkerJobRouteRows{
				values: []pgQueWorkerJobRouteRow{
					{jobID: "job-a", queueName: "default"},
				},
			}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	err := q.ensureRunRoutesCached(ctx, []*domain.JobRun{
		{ID: "run-a", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-b", JobID: "job-b", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
	})
	require.Error(t, err)
	require.Contains(
		t, err.Error(), "missing job job-b")
}

func TestPgQueSendReadyEventsSkipsNoQueuedRuns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Failf(t, "test failure",

				"unexpected Query SQL = %q", sql)
			return nil, nil
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			require.Failf(t, "test failure",

				"unexpected QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure",

				"unexpected Exec SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	err := q.sendReadyEvents(ctx, db, []*domain.JobRun{
		nil,
		{ID: "run-delayed", Status: domain.RunStateScheduled, ExecutionMode: domain.ExecutionModeWorker, JobID: "job-a"},
		{ID: "run-complete", Status: domain.RunStateCompleted},
	})
	require.NoError(t, err)
}

func TestPgQueEnsureRunRoutesCachedSkipsNoQueuedRuns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Failf(t, "test failure",

				"unexpected Query SQL = %q", sql)
			return nil, nil
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			require.Failf(t, "test failure",

				"unexpected QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure",

				"unexpected Exec SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	err := q.ensureRunRoutesCached(ctx, []*domain.JobRun{
		{ID: "run-delayed", Status: domain.RunStateScheduled, ExecutionMode: domain.ExecutionModeWorker, JobID: "job-a"},
		{ID: "run-complete", Status: domain.RunStateCompleted},
	})
	require.NoError(t, err)
}

func BenchmarkPgQueEnsureRunRoutesCachedHTTPBatch(b *testing.B) {
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	q.routeState(pgQueHTTPRouteKey).configured.Store(true)
	runs := []*domain.JobRun{
		{ID: "run-a", Status: domain.RunStateQueued},
		{ID: "run-b", Status: domain.RunStateQueued},
		{ID: "run-c", Status: domain.RunStateQueued},
		{ID: "run-d", Status: domain.RunStateQueued},
	}

	b.ReportAllocs()
	for b.Loop() {
		pgQueReadyEmitBatchErrBenchmarkSink = q.ensureRunRoutesCached(context.Background(), runs)
	}
}

func BenchmarkPgQueReadyRunsForEventsNoQueuedRuns(b *testing.B) {
	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	runs := []*domain.JobRun{
		nil,
		{ID: "run-delayed-a", Status: domain.RunStateScheduled, ExecutionMode: domain.ExecutionModeWorker, JobID: "job-a"},
		{ID: "run-completed-a", Status: domain.RunStateCompleted, ExecutionMode: domain.ExecutionModeHTTP},
		{ID: "run-delayed-b", Status: domain.RunStateScheduled, ExecutionMode: domain.ExecutionModeWorker, JobID: "job-b"},
		{ID: "run-failed-a", Status: domain.RunStateFailed, ExecutionMode: domain.ExecutionModeHTTP},
	}

	b.ReportAllocs()
	for b.Loop() {
		readyRuns, _, err := q.readyRunsForEvents(context.Background(), q.db, runs)
		if err != nil {
			b.Fatal(err)
		}
		pgQueReadyRunsBenchmarkSink = readyRuns
	}
}

func BenchmarkPgQueReadyRunsForEventsSingleWorkerJob(b *testing.B) {
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			if !strings.Contains(sql, "FROM jobs") {
				b.Fatalf("unexpected Query SQL = %q", sql)
			}
			return &pgQueWorkerJobRouteRows{
				values: []pgQueWorkerJobRouteRow{
					{jobID: "job-a", queueName: "default", environmentID: "prod"},
				},
			}, nil
		},
	}
	q := NewPgQueQueue(db, nil, PgQueConfig{})
	runs := []*domain.JobRun{
		{
			ID:            "run-a",
			JobID:         "job-a",
			ProjectID:     "project-a",
			Status:        domain.RunStateQueued,
			ExecutionMode: domain.ExecutionModeWorker,
		},
		{
			ID:            "run-b",
			JobID:         "job-a",
			ProjectID:     "project-a",
			Status:        domain.RunStateQueued,
			ExecutionMode: domain.ExecutionModeWorker,
		},
		{
			ID:            "run-c",
			JobID:         "job-a",
			ProjectID:     "project-a",
			Status:        domain.RunStateQueued,
			ExecutionMode: domain.ExecutionModeWorker,
		},
	}

	b.ReportAllocs()
	for b.Loop() {
		readyRuns, _, err := q.readyRunsForEvents(ctx, db, runs)
		if err != nil {
			b.Fatal(err)
		}
		pgQueReadyRunsBenchmarkSink = readyRuns
	}
}

func TestPgQueSendFreshReadyEventsFetchesWorkerRoutesButNotGenerations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var jobRouteQueries int
	var generationQueries int
	var queryRowCalls int
	var recordCalls int
	gotJobIDs := []string{}
	sentEvents := map[string]pgQueReadyEvent{}

	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "FROM jobs"):
				jobRouteQueries++
				jobIDs, ok := args[0].([]string)
				require.True(t, ok)
				gotJobIDs = append([]string(nil), jobIDs...)
				return &pgQueWorkerJobRouteRows{
					values: []pgQueWorkerJobRouteRow{
						{jobID: "job-a", queueName: "default", environmentID: "prod"},
						{jobID: "job-b", queueName: "bulk"},
					},
				}, nil
			case strings.Contains(sql, "SELECT id, ready_generation"):
				generationQueries++
				require.Failf(t, "test failure", "fresh ready events must not query generations: %q", sql)
				return nil, nil
			default:
				require.Failf(t, "test failure", "unexpected Query SQL = %q", sql)
				return nil, nil
			}
		},
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			queryRowCalls++
			require.Failf(t, "test failure", "unexpected QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			if strings.Contains(sql, "strait_pgque_ready_events") {
				recordCalls++
				return pgconn.CommandTag{}, nil
			}
			require.Contains(t, sql, "pgque.send_batch")
			payloads, ok := args[2].([]string)
			require.True(t, ok)
			for _, payload := range payloads {
				var event pgQueReadyEvent
				require.NoError(t, json.Unmarshal([]byte(payload), &event))
				sentEvents[event.RunID] = event
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueWorkerRouteKey("project-a", "default", "prod")).configured.Store(true)
	q.routeState(pgQueWorkerRouteKey("project-a", "critical", "prod")).configured.Store(true)
	q.routeState(pgQueWorkerRouteKey("project-b", "bulk", "")).configured.Store(true)

	runs := []*domain.JobRun{
		{ID: "run-a", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, Priority: 9, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-b", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, Priority: 8, ExecutionMode: domain.ExecutionModeWorker, QueueName: "critical"},
		{ID: "run-c", JobID: "job-b", ProjectID: "project-b", Status: domain.RunStateQueued, Priority: 7, ExecutionMode: domain.ExecutionModeWorker},
	}
	require.NoError(t, q.sendFreshReadyEvents(ctx, db, runs))
	require.Equal(t, 1, jobRouteQueries)
	require.True(t, slices.Equal(gotJobIDs, []string{"job-a", "job-b"}))
	require.Equal(t, 0, generationQueries)
	require.Equal(t, 0, queryRowCalls)
	require.Equal(t, 1, recordCalls)
	require.Len(t, sentEvents, 3)

	wantEvents := map[string]pgQueReadyEvent{
		"run-a": {RunID: "run-a", RouteKey: pgQueWorkerRouteKey("project-a", "default", "prod"), Generation: pgQueInitialReadyGeneration, Priority: 9},
		"run-b": {RunID: "run-b", RouteKey: pgQueWorkerRouteKey("project-a", "critical", "prod"), Generation: pgQueInitialReadyGeneration, Priority: 8},
		"run-c": {RunID: "run-c", RouteKey: pgQueWorkerRouteKey("project-b", "bulk", ""), Generation: pgQueInitialReadyGeneration, Priority: 7},
	}
	for runID, want := range wantEvents {
		require.Equal(t, want, sentEvents[runID])
	}
}

func TestPgQueReadyRunsForEventsFailsWhenWorkerJobMissing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Contains(
				t, sql, "FROM jobs")

			return &pgQueWorkerJobRouteRows{
				values: []pgQueWorkerJobRouteRow{
					{jobID: "job-a", queueName: "default"},
				},
			}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	_, _, err := q.readyRunsForEvents(ctx, db, []*domain.JobRun{
		{ID: "run-a", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-b", JobID: "job-b", ProjectID: "project-b", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
	})
	require.Error(t, err)
	require.Contains(
		t, err.Error(), "missing job job-b")
}

func TestPgQueReadyRunsForEventsKeepsDistinctWorkerRouteOverrides(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Contains(t, sql, "FROM jobs")
			return &pgQueWorkerJobRouteRows{
				values: []pgQueWorkerJobRouteRow{
					{jobID: "job-a", queueName: "default", environmentID: "prod"},
				},
			}, nil
		},
	}
	q := NewPgQueQueue(db, nil, PgQueConfig{})

	readyRuns, runIDs, err := q.readyRunsForEvents(ctx, db, []*domain.JobRun{
		{ID: "run-a", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
		{ID: "run-b", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker, QueueName: "critical"},
		{ID: "run-c", JobID: "job-a", ProjectID: "project-a", Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeWorker},
	})
	require.NoError(t, err)
	require.True(t, slices.Equal(runIDs, []string{"run-a", "run-b", "run-c"}))
	require.Len(t, readyRuns, 3)
	require.Equal(t, pgQueWorkerRouteKey("project-a", "default", "prod"), readyRuns[0].routeKey)
	require.Equal(t, pgQueWorkerRouteKey("project-a", "critical", "prod"), readyRuns[1].routeKey)
	require.Equal(t, pgQueWorkerRouteKey("project-a", "default", "prod"), readyRuns[2].routeKey)
}

func TestPgQueSendReadyEventsFailsWhenGenerationMissing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			require.Contains(
				t, sql, "ready_generation")

			return &pgQueGenerationRows{
				values: []pgQueGenerationRow{
					{runID: "run-a", generation: 11},
				},
			}, nil
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure",

				"unexpected Exec SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueHTTPRouteKey).configured.Store(true)

	err := q.sendReadyEvents(ctx, db, []*domain.JobRun{
		{ID: "run-a", Status: domain.RunStateQueued},
		{ID: "run-b", Status: domain.RunStateQueued},
	})
	require.Error(t, err)
	require.Contains(
		t, err.Error(), "missing run run-b")
}

func TestPgQueRecordReadyEmitBatchRejectsMismatchedInputs(t *testing.T) {
	t.Parallel()
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure",

				"unexpected Exec SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	err := q.recordReadyEmitBatch(context.Background(), db, []string{"run-a"}, nil)
	require.Error(t, err)
	require.Contains(
		t, err.Error(), "mismatched id/generation counts")
}

func TestPgQueRecordReadyEmitBatchSkipsEmptyAndWrapsExecError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var execCalls int
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			execCalls++
			require.Contains(t, sql, "strait_pgque_ready_events")
			return pgconn.CommandTag{}, errors.New("insert failed")
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	require.NoError(t, q.recordReadyEmitBatch(ctx, db, nil, nil))
	require.Equal(t, 0, execCalls)

	err := q.recordReadyEmitBatch(ctx, db, []string{"run-a"}, []int64{3})
	require.ErrorContains(t, err, "pgque record ready emits")
	require.Equal(t, 1, execCalls)
}

func TestPgQueReconcileReadyRunsHandlesEmptyAndErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("non positive limit skips query", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				require.Failf(t, "test failure", "unexpected Query SQL = %q", sql)
				return nil, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ReconcileReadyRuns(ctx, 0)

		require.NoError(t, err)
		require.Zero(t, count)
	})

	t.Run("query error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("query failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "FROM runs r")
				return nil, wantErr
			},
		}
		leader := pgQueLeaderDB(&readyMockTx{queryFn: db.queryFn, execFn: db.execFn})
		q := NewPgQueQueue(leader, NewPostgresRunWriter(leader), PgQueConfig{})

		count, err := q.ReconcileReadyRuns(ctx, 1)

		require.ErrorContains(t, err, "pgque reconcile ready runs: query")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
	})

	t.Run("scan error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("scan failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
				return &claimScanErrorRows{err: wantErr}, nil
			},
		}
		leader := pgQueLeaderDB(&readyMockTx{queryFn: db.queryFn, execFn: db.execFn})
		q := NewPgQueQueue(leader, NewPostgresRunWriter(leader), PgQueConfig{})

		count, err := q.ReconcileReadyRuns(ctx, 1)

		require.ErrorContains(t, err, "pgque reconcile ready runs: scan")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
	})

	t.Run("rows error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("rows failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
				return routeErrorRows{err: wantErr}, nil
			},
		}
		leader := pgQueLeaderDB(&readyMockTx{queryFn: db.queryFn, execFn: db.execFn})
		q := NewPgQueQueue(leader, NewPostgresRunWriter(leader), PgQueConfig{})

		count, err := q.ReconcileReadyRuns(ctx, 1)

		require.ErrorContains(t, err, "pgque reconcile ready runs: rows")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
	})

	t.Run("empty rows", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{
			queryFn: func(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
				return routeErrorRows{}, nil
			},
		}
		leader := pgQueLeaderDB(&readyMockTx{queryFn: db.queryFn, execFn: db.execFn})
		q := NewPgQueQueue(leader, NewPostgresRunWriter(leader), PgQueConfig{})

		count, err := q.ReconcileReadyRuns(ctx, 1)

		require.NoError(t, err)
		require.Zero(t, count)
	})

	t.Run("send ready event error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("send failed")
		var queryCalls int
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				queryCalls++
				if strings.Contains(sql, "FROM runs r") {
					return &pgQueReconcileReadyRows{
						values: []domain.JobRun{{
							ID:            "run-a",
							JobID:         "job-a",
							ProjectID:     "project-a",
							Status:        domain.RunStateQueued,
							Attempt:       1,
							Priority:      5,
							ExecutionMode: domain.ExecutionModeHTTP,
						}},
					}, nil
				}
				require.Contains(t, sql, "ready_generation")
				return &pgQueGenerationRows{
					values: []pgQueGenerationRow{{runID: "run-a", generation: 2}},
				}, nil
			},
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "pgque.send_batch")
				return pgconn.CommandTag{}, wantErr
			},
		}
		leader := pgQueLeaderDB(&readyMockTx{queryFn: db.queryFn, execFn: db.execFn})
		q := NewPgQueQueue(leader, NewPostgresRunWriter(leader), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		count, err := q.ReconcileReadyRuns(ctx, 1)

		require.ErrorContains(t, err, "pgque send ready event batch")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
		require.Equal(t, 2, queryCalls)
	})

	t.Run("another process holds the leader lock", func(t *testing.T) {
		t.Parallel()
		tx := &readyMockTx{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				require.Failf(t, "test failure", "unexpected Query SQL = %q", sql)
				return nil, nil
			},
			queryRowFn: func(context.Context, string, ...any) pgx.Row { return pgQueLeaderRow(false) },
		}
		db := &mockTxDBTX{beginFn: func(context.Context) (pgx.Tx, error) { return tx, nil }}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ReconcileReadyRuns(ctx, 1)

		require.NoError(t, err)
		require.Zero(t, count)
	})
}

func TestPgQueActivateDueRunsHandlesGuardsEmptyPromotionAndCommitErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("non positive limit skips transaction", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ActivateDueRuns(ctx, 0)

		require.NoError(t, err)
		require.Zero(t, count)
	})

	t.Run("requires transaction support", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ActivateDueRuns(ctx, 1)

		require.ErrorContains(t, err, "requires transaction support")
		require.Zero(t, count)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("begin failed")
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return nil, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ActivateDueRuns(ctx, 1)

		require.ErrorContains(t, err, "pgque activate due runs: begin tx")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
	})

	t.Run("empty promotion commits", func(t *testing.T) {
		t.Parallel()
		tx := &readyMockTx{
			queryRowFn: pgQueLeaderQueryRow,
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return routeErrorRows{}, nil
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ActivateDueRuns(ctx, 1)

		require.NoError(t, err)
		require.Zero(t, count)
		require.Equal(t, 1, tx.commitCalls)
		require.Equal(t, 1, tx.rollbackCalls)
	})

	t.Run("empty promotion commit error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("commit failed")
		tx := &readyMockTx{
			commitErr:  wantErr,
			queryRowFn: pgQueLeaderQueryRow,
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return routeErrorRows{}, nil
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.ActivateDueRuns(ctx, 1)

		require.ErrorContains(t, err, "pgque activate due runs: commit")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
	})
}

func TestPgQueActivateDueRunsSendsReadyEventsAndHandlesCommitErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	newTx := func(t *testing.T, execErr func(string) error, commitErr error) *readyMockTx {
		t.Helper()
		queryCalls := 0
		return &readyMockTx{
			commitErr:  commitErr,
			queryRowFn: pgQueLeaderQueryRow,
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				queryCalls++
				switch queryCalls {
				case 1, 3:
					require.Contains(t, sql, "scheduled_at <= now()")
					return routeErrorRows{}, nil
				case 2:
					require.Contains(t, sql, "next_retry_at <= now()")
					return &pgQueClaimedRunRows{
						values: []domain.JobRun{{
							ID:            "run-a",
							JobID:         "job-a",
							ProjectID:     "project-a",
							Status:        domain.RunStateQueued,
							Attempt:       1,
							Priority:      6,
							ExecutionMode: domain.ExecutionModeHTTP,
						}},
					}, nil
				case 4:
					require.Contains(t, sql, "state = 'waiting'")
					return routeErrorRows{}, nil
				case 5:
					require.Contains(t, sql, "ready_generation")
					return &pgQueGenerationRows{
						values: []pgQueGenerationRow{{runID: "run-a", generation: 9}},
					}, nil
				default:
					require.Failf(t, "test failure", "unexpected Query SQL = %q", sql)
					return nil, nil
				}
			},
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				if execErr != nil {
					if err := execErr(sql); err != nil {
						return pgconn.CommandTag{}, err
					}
				}
				return pgconn.CommandTag{}, nil
			},
		}
	}

	t.Run("commit error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("commit failed")
		tx := newTx(t, nil, wantErr)
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		count, err := q.ActivateDueRuns(ctx, 2)

		require.ErrorContains(t, err, "pgque activate due runs: commit")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
		require.Equal(t, 1, tx.commitCalls)
	})
}

func TestPgQueRequeuePausedJobRunsHandlesGuardsEmptyAndCommitErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("empty pipeline id skips transaction", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.RequeuePausedJobRuns(ctx, "")

		require.NoError(t, err)
		require.Zero(t, count)
	})

	t.Run("requires transaction support", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.RequeuePausedJobRuns(ctx, "pipeline-run-a")

		require.ErrorContains(t, err, "requires transaction support")
		require.Zero(t, count)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("begin failed")
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return nil, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.RequeuePausedJobRuns(ctx, "pipeline-run-a")

		require.ErrorContains(t, err, "pgque requeue paused job runs: begin tx")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
	})

	t.Run("empty requeue commits", func(t *testing.T) {
		t.Parallel()
		tx := &readyMockTx{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return routeErrorRows{}, nil
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.RequeuePausedJobRuns(ctx, "pipeline-run-a")

		require.NoError(t, err)
		require.Zero(t, count)
		require.Equal(t, 1, tx.commitCalls)
		require.Equal(t, 1, tx.rollbackCalls)
	})

	t.Run("commit error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("commit failed")
		tx := &readyMockTx{
			commitErr: wantErr,
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return routeErrorRows{}, nil
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		count, err := q.RequeuePausedJobRuns(ctx, "pipeline-run-a")

		require.ErrorContains(t, err, "pgque requeue paused job runs: commit")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
		require.Equal(t, 1, tx.commitCalls)
	})

	t.Run("send ready event error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("generation failed")
		queryCalls := 0
		tx := &readyMockTx{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				queryCalls++
				if queryCalls == 1 {
					require.Contains(t, sql, "pipeline_step_runs")
					return &pgQueClaimedRunRows{
						values: []domain.JobRun{{
							ID:            "run-a",
							JobID:         "job-a",
							ProjectID:     "project-a",
							Status:        domain.RunStateQueued,
							Attempt:       1,
							Priority:      4,
							ExecutionMode: domain.ExecutionModeHTTP,
						}},
					}, nil
				}
				require.Contains(t, sql, "ready_generation")
				return nil, wantErr
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		count, err := q.RequeuePausedJobRuns(ctx, "pipeline-run-a")

		require.ErrorContains(t, err, "pgque ready generations")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, count)
		require.Zero(t, tx.commitCalls)
	})
}

func BenchmarkPgQueRecordReadyEmitBatch(b *testing.B) {
	db := &mockDBTX{}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	runIDs := []string{
		"run-1",
		"run-2",
		"run-3",
		"run-4",
		"run-5",
		"run-6",
		"run-7",
		"run-8",
	}
	readyGenerations := []int64{1, 2, 3, 4, 5, 6, 7, 8}

	b.ReportAllocs()
	for b.Loop() {
		pgQueReadyEmitBatchErrBenchmarkSink = q.recordReadyEmitBatch(context.Background(), db, runIDs, readyGenerations)
	}
}

func TestPgQueEnqueueNonTxEmitsFreshReadyEventOnlyForReadyRuns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("ready run", func(t *testing.T) {
		t.Parallel()
		var inserted bool
		var sendCalls int
		var recordCalls int
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO runs")
				return &mockRow{scanFn: func(dest ...any) error {
					inserted = true
					return assignTimeDest(dest[0], time.Now())
				}}
			},
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				switch {
				case strings.Contains(sql, "pgque.send"):
					sendCalls++
					require.Equal(t, pgQueReadyEventType, args[1])
					assertPgQueReadyEvent(t, args[2].(string), pgQueReadyEvent{
						RunID:      "run-ready",
						RouteKey:   pgQueHTTPRouteKey,
						Generation: pgQueInitialReadyGeneration,
						Priority:   3,
					})
				case strings.Contains(sql, "strait_pgque_ready_events"):
					recordCalls++
					require.True(t, slices.Equal(args[0].([]string), []string{"run-ready"}))
					require.True(t, slices.Equal(args[1].([]int64), []int64{pgQueInitialReadyGeneration}))
				default:
					require.Failf(t, "test failure", "unexpected Exec SQL = %q", sql)
				}
				return pgconn.CommandTag{}, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		err := q.Enqueue(ctx, &domain.JobRun{
			ID:        "run-ready",
			JobID:     "job-a",
			ProjectID: "project-a",
			Priority:  3,
		})

		require.NoError(t, err)
		require.True(t, inserted)
		require.Equal(t, 1, sendCalls)
		require.Equal(t, 1, recordCalls)
	})

	t.Run("future scheduled run", func(t *testing.T) {
		t.Parallel()
		future := time.Now().Add(time.Hour)
		var insertedStatus domain.RunStateName
		var execCalls int
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO runs")
				insertedStatus = domain.RunStateName(args[runStateArg].(string))
				require.Equal(t, true, args[runFollowsScheduleArg], "the statement decides the state by the database clock")
				return &mockRow{scanFn: func(dest ...any) error {
					assignInsertedState(dest, args)
					return assignTimeDest(dest[0], time.Now())
				}}
			},
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				execCalls++
				require.Failf(t, "test failure", "unexpected Exec SQL = %q", sql)
				return pgconn.CommandTag{}, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		run := &domain.JobRun{
			ID:          "run-delayed",
			JobID:       "job-a",
			ProjectID:   "project-a",
			ScheduledAt: &future,
		}
		err := q.Enqueue(ctx, run)

		require.NoError(t, err)
		require.Equal(t, domain.RunStateScheduled, run.Status)
		require.Equal(t, domain.RunStateQueued, insertedStatus, "the run goes in asking to follow its schedule")
		require.Zero(t, execCalls)
	})
}

func TestPgQueEnqueueTransactionalRouteBeginCommitAndSendErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("route cache error prevents transaction", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("route lookup failed")
		var began bool
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				began = true
				return &readyMockTx{}, nil
			},
		}
		db.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
			require.Contains(t, sql, "FROM jobs")
			return &mockRow{scanFn: func(...any) error { return wantErr }}
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		err := q.Enqueue(ctx, &domain.JobRun{
			ID:            "run-worker",
			JobID:         "job-a",
			ProjectID:     "project-a",
			ExecutionMode: domain.ExecutionModeWorker,
		})

		require.ErrorContains(t, err, "pgque worker route lookup")
		require.ErrorIs(t, err, wantErr)
		require.False(t, began)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("begin failed")
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return nil, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		err := q.Enqueue(ctx, &domain.JobRun{ID: "run-a", JobID: "job-a", ProjectID: "project-a", IdempotencyKey: "key-a"})

		require.ErrorContains(t, err, "pgque enqueue: begin tx")
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("a run with nothing to claim is one statement and its failure begins no transaction", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("insert failed")
		var began bool
		var statements []string
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				began = true
				return &readyMockTx{}, nil
			},
		}
		db.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
			statements = append(statements, sql)
			return &mockRow{scanFn: func(...any) error { return wantErr }}
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		err := q.Enqueue(ctx, &domain.JobRun{ID: "run-a", JobID: "job-a", ProjectID: "project-a"})

		require.ErrorIs(t, err, wantErr)
		require.False(t, began)
		require.Len(t, statements, 1)
		require.Contains(t, statements[0], "INSERT INTO runs")
		require.Contains(t, statements[0], "pgque.send")
	})

	t.Run("commit error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("commit failed")
		tx := &readyMockTx{
			commitErr: wantErr,
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				if strings.Contains(sql, "trigger_keys") {
					return &mockRow{scanFn: func(dest ...any) error {
						*dest[0].(*string) = "key-row"
						*dest[1].(*string) = "run-delayed"
						return nil
					}}
				}
				require.Contains(t, sql, "INSERT INTO runs")
				return &mockRow{scanFn: func(dest ...any) error {
					return assignTimeDest(dest[0], time.Now())
				}}
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		future := time.Now().Add(time.Hour)
		err := q.Enqueue(ctx, &domain.JobRun{
			ID:             "run-delayed",
			JobID:          "job-a",
			ProjectID:      "project-a",
			IdempotencyKey: "key-a",
			ScheduledAt:    &future,
		})

		require.ErrorContains(t, err, "pgque enqueue: commit")
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, 1, tx.commitCalls)
		require.Equal(t, 1, tx.rollbackCalls)
	})
}

func TestPgQueEnqueueInTxHandlesMarkWriterAndNonReadyPaths(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("run writer error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("insert failed")
		tx := &readyMockTx{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO runs")
				return &mockRow{scanFn: func(...any) error { return wantErr }}
			},
		}
		q := NewPgQueQueue(tx, NewPostgresRunWriter(tx), PgQueConfig{})

		err := q.EnqueueInTx(ctx, tx, &domain.JobRun{ID: "run-a", JobID: "job-a", ProjectID: "project-a"})

		require.ErrorContains(t, err, "enqueue run in tx")
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("non ready run skips ready event", func(t *testing.T) {
		t.Parallel()
		future := time.Now().Add(time.Hour)
		var inserted bool
		var sendCalls int
		tx := &readyMockTx{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "pgque.send") || strings.Contains(sql, "strait_pgque_ready_events") {
					sendCalls++
				}
				return pgconn.CommandTag{}, nil
			},
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO runs")
				return &mockRow{scanFn: func(dest ...any) error {
					inserted = true
					assignInsertedState(dest, args)
					return assignTimeDest(dest[0], time.Now())
				}}
			},
		}
		q := NewPgQueQueue(tx, NewPostgresRunWriter(tx), PgQueConfig{})

		run := &domain.JobRun{ID: "run-delayed", JobID: "job-a", ProjectID: "project-a", ScheduledAt: &future}
		err := q.EnqueueInTx(ctx, tx, run)

		require.NoError(t, err)
		require.True(t, inserted)
		require.Equal(t, domain.RunStateScheduled, run.Status)
		require.Zero(t, sendCalls)
	})
}

func TestPgQueEnqueueBatchHandlesEmptyNonTxAndTransactionalErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("empty batch", func(t *testing.T) {
		t.Parallel()
		db := &mockBatchDB{}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		inserted, err := q.EnqueueBatch(ctx, nil)

		require.NoError(t, err)
		require.Zero(t, inserted)
		require.Empty(t, db.getExecCalls())
	})

	t.Run("route cache error", func(t *testing.T) {
		t.Parallel()
		db := &mockBatchDB{}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{
			ID:            "run-worker",
			JobID:         "",
			ProjectID:     "project-a",
			ExecutionMode: domain.ExecutionModeWorker,
		}})

		require.ErrorContains(t, err, "missing job id")
		require.Zero(t, inserted)
	})

	t.Run("non transactional writer error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("insert failed")
		db := &mockBatchDB{insertErr: wantErr}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{
			ID:        "run-a",
			JobID:     "job-a",
			ProjectID: "project-a",
		}})

		require.ErrorIs(t, err, wantErr)
		require.Zero(t, inserted)
	})

	t.Run("non transactional ready event error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("send failed")
		db := &mockBatchDB{
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "pgque.send_batch") {
					return pgconn.CommandTag{}, wantErr
				}
				return pgconn.CommandTag{}, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{
			ID:        "run-a",
			JobID:     "job-a",
			ProjectID: "project-a",
		}})

		require.ErrorContains(t, err, "pgque send ready event batch")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, inserted)
	})

	t.Run("transaction begin error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("begin failed")
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return nil, wantErr
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{ID: "run-a", JobID: "job-a", ProjectID: "project-a"}})

		require.ErrorContains(t, err, "pgque enqueue batch: begin tx")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, inserted)
	})

	t.Run("transaction writer error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("insert failed")
		tx := &readyMockTx{queryFn: answerRunInsert(wantErr)}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{ID: "run-a", JobID: "job-a", ProjectID: "project-a"}})

		require.ErrorContains(t, err, "enqueue batch")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, inserted)
	})

	t.Run("transaction ready event error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("send failed")
		tx := &readyMockTx{
			queryFn: answerRunInsert(nil),
			execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "pgque.send_batch") {
					return pgconn.CommandTag{}, wantErr
				}
				return pgconn.CommandTag{}, nil
			},
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
		q.routeState(pgQueHTTPRouteKey).configured.Store(true)

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{ID: "run-a", JobID: "job-a", ProjectID: "project-a"}})

		require.ErrorContains(t, err, "pgque send ready event batch")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, inserted)
	})

	t.Run("transaction commit error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("commit failed")
		future := time.Now().Add(time.Hour)
		tx := &readyMockTx{
			commitErr: wantErr,
			queryFn:   answerRunInsert(nil),
		}
		db := &mockTxDBTX{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}
		q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

		inserted, err := q.EnqueueBatch(ctx, []*domain.JobRun{{
			ID:          "run-delayed",
			JobID:       "job-a",
			ProjectID:   "project-a",
			ScheduledAt: &future,
		}})

		require.ErrorContains(t, err, "pgque enqueue batch: commit")
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, inserted)
		require.Equal(t, 1, tx.commitCalls)
		require.Equal(t, 1, tx.rollbackCalls)
	})
}

func TestNormalizePgQueEnqueueStatus(t *testing.T) {
	t.Parallel()
	t.Run("nil run", func(t *testing.T) {
		t.Parallel()
		require.False(t, normalizePgQueEnqueueStatus(nil))
	})

	t.Run("terminal run is not ready", func(t *testing.T) {
		t.Parallel()
		run := &domain.JobRun{Status: domain.RunStateCompleted}

		require.False(t, normalizePgQueEnqueueStatus(run))
		require.Equal(t, domain.RunStateCompleted, run.Status)
	})

	t.Run("blank status becomes queued", func(t *testing.T) {
		t.Parallel()
		run := &domain.JobRun{}

		require.True(t, normalizePgQueEnqueueStatus(run))
		require.Equal(t, domain.RunStateQueued, run.Status)
	})

	t.Run("future schedule becomes delayed", func(t *testing.T) {
		t.Parallel()
		future := time.Now().Add(time.Hour)
		run := &domain.JobRun{ScheduledAt: &future}

		require.False(t, normalizePgQueEnqueueStatus(run))
		require.Equal(t, domain.RunStateScheduled, run.Status)
	})

	t.Run("past schedule stays queued", func(t *testing.T) {
		t.Parallel()
		past := time.Now().Add(-time.Hour)
		run := &domain.JobRun{ScheduledAt: &past}

		require.True(t, normalizePgQueEnqueueStatus(run))
		require.Equal(t, domain.RunStateQueued, run.Status)
	})
}

func TestPgQueEnqueueExistingSendsReadyEventForQueuedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var sentPayload string
	var tickedQueue string
	db := &mockDBTX{
		queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
			require.Contains(
				t, sql, "ready_generation")
			require.False(t, len(args) != 1 || args[0] != "run-queued")

			return &mockRow{scanFn: func(dest ...any) error {
				generation, ok := dest[0].(*int64)
				if !ok {
					return errors.New("generation destination is not *int64")
				}
				*generation = 7
				return nil
			}}
		},
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			switch {
			case strings.Contains(sql, "pgque.send"):
				if len(args) != 3 {
					require.Failf(t, "test failure",

						"pgque.send args = %+v, want queue, event type, and payload", args)
				}
				eventType, ok := args[1].(string)
				if !ok || eventType != pgQueReadyEventType {
					require.Failf(t, "test failure",

						"pgque.send event type = %v, want %s", args[1], pgQueReadyEventType)
				}
				payload, ok := args[2].(string)
				if !ok {
					require.Failf(t, "test failure",

						"pgque.send payload arg type = %T, want string", args[2])
				}
				sentPayload = payload
			case strings.Contains(sql, "pgque.ticker"):
				if len(args) != 1 {
					require.Failf(t, "test failure",

						"pgque.ticker args = %+v, want queue", args)
				}
				queueName, ok := args[0].(string)
				if !ok {
					require.Failf(t, "test failure",

						"pgque.ticker queue arg type = %T, want string", args[0])
				}
				tickedQueue = queueName
			case strings.Contains(sql, "strait_pgque_ready_events"):
				if len(args) != 2 {
					require.Failf(t, "test failure",

						"ready emit marker args = %+v, want run ids and generations", args)
				}
				runIDs, ok := args[0].([]string)
				if !ok {
					require.Failf(t, "test failure",

						"ready emit marker run id arg type = %T, want []string", args[0])
				}
				generations, ok := args[1].([]int64)
				if !ok {
					require.Failf(t, "test failure",

						"ready emit marker generation arg type = %T, want []int64", args[1])
				}
				if !slices.Equal(runIDs, []string{"run-queued"}) || !slices.Equal(generations, []int64{7}) {
					require.Failf(t, "test failure",

						"ready emit marker = %v/%v, want run-queued generation 7", runIDs, generations)
				}
			default:
				require.Failf(t, "test failure", "unexpected Exec SQL = %q", sql)
			}
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	q.routeState(pgQueHTTPRouteKey).configured.Store(true)

	run := &domain.JobRun{
		ID:       "run-queued",
		Status:   domain.RunStateQueued,
		Priority: 9,
	}
	require.NoError(t, q.EnqueueExisting(ctx,
		run))

	var event pgQueReadyEvent
	require.NoError(t, json.
		Unmarshal([]byte(
			sentPayload,
		), &event))
	require.False(t, event.RunID !=
		run.ID ||
		event.RouteKey !=
			pgQueHTTPRouteKey ||
		event.
			Generation !=
			7 ||
		event.Priority != 9)
	require.Equal(t, pgQueQueueName(pgQueHTTPRouteKey),
		tickedQueue,
	)
}

func TestPgQueEnqueueExistingIgnoresNonQueuedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := &mockDBTX{
		queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
			require.Failf(t, "test failure",

				"unexpected QueryRow SQL = %q", sql)
			return &mockRow{}
		},
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			require.Failf(t, "test failure",

				"unexpected Exec SQL = %q", sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	require.NoError(t, q.EnqueueExisting(ctx,
		&domain.JobRun{
			ID: "run-done",

			Status: domain.
				RunStateCompleted,
		},
	))
}

type pgQueGenerationRow struct {
	runID      string
	generation int64
	canBlock   bool
}

type pgQueWorkerJobRouteRow struct {
	jobID         string
	queueName     string
	environmentID string
}

type pgQueWorkerJobRouteRows struct {
	values []pgQueWorkerJobRouteRow
	idx    int
}

func (r *pgQueWorkerJobRouteRows) Close() {}

func (r *pgQueWorkerJobRouteRows) Err() error { return nil }

func (r *pgQueWorkerJobRouteRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *pgQueWorkerJobRouteRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *pgQueWorkerJobRouteRows) Next() bool {
	if r.idx >= len(r.values) {
		return false
	}
	r.idx++
	return true
}

func (r *pgQueWorkerJobRouteRows) Scan(dest ...any) error {
	if len(dest) != 3 {
		return errors.New("pgQueWorkerJobRouteRows: expected three destinations")
	}
	jobID, ok := dest[0].(*string)
	if !ok {
		return errors.New("pgQueWorkerJobRouteRows: job id destination is not *string")
	}
	queueName, ok := dest[1].(*string)
	if !ok {
		return errors.New("pgQueWorkerJobRouteRows: queue destination is not *string")
	}
	environmentID, ok := dest[2].(*string)
	if !ok {
		return errors.New("pgQueWorkerJobRouteRows: environment destination is not *string")
	}
	row := r.values[r.idx-1]
	*jobID = row.jobID
	*queueName = row.queueName
	*environmentID = row.environmentID
	return nil
}

func (r *pgQueWorkerJobRouteRows) Values() ([]any, error) { return nil, nil }

func (r *pgQueWorkerJobRouteRows) TypeMap() *pgtype.Map { return nil }

func (r *pgQueWorkerJobRouteRows) RawValues() [][]byte { return nil }

func (r *pgQueWorkerJobRouteRows) Conn() *pgx.Conn { return nil }

type claimScanErrorRows struct {
	err     error
	scanned bool
}

func (r *claimScanErrorRows) Close() {}

func (r *claimScanErrorRows) Err() error { return nil }

func (r *claimScanErrorRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *claimScanErrorRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *claimScanErrorRows) Next() bool {
	if r.scanned {
		return false
	}
	r.scanned = true
	return true
}

func (r *claimScanErrorRows) Scan(...any) error { return r.err }

func (r *claimScanErrorRows) Values() ([]any, error) { return nil, nil }

func (r *claimScanErrorRows) TypeMap() *pgtype.Map { return nil }

func (r *claimScanErrorRows) RawValues() [][]byte { return nil }

func (r *claimScanErrorRows) Conn() *pgx.Conn { return nil }

// pgQueClaimDB answers the batch a claim sends and the batch that parks what
// the claim left blocked.
type pgQueClaimDB struct {
	mockDBTX

	claimFn  func() ([]domain.JobRun, []pgQueGenerationRow, error)
	closeErr error
	// stillQueued is what the park batch leaves queued and not parked.
	stillQueued  []pgQueGenerationRow
	parkCloseErr error
	batches      int
}

func (m *pgQueClaimDB) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if len(batch.QueuedQueries) > 0 && strings.Contains(batch.QueuedQueries[0].SQL, "queue_receive") {
		return &pgQueReceiveBatchResults{ctx: ctx, db: &m.mockDBTX, batch: batch}
	}
	m.batches++
	if m.batches > 1 {
		return &pgQueParkBatchResults{pgQueClaimBatchResults{queued: m.stillQueued, closeErr: m.parkCloseErr}}
	}
	claimed, queued, err := m.claimFn()
	return &pgQueClaimBatchResults{claimed: claimed, queued: queued, err: err, closeErr: m.closeErr}
}

// pgQueReceiveBatchResults answers the receive and lag batch from the mock's own query funcs, so a
// test that scripts queue_receive and the lag read sees them whether they travel alone or together.
type pgQueReceiveBatchResults struct {
	ctx   context.Context //nolint:containedctx // pgx.BatchResults methods take no context
	db    *mockDBTX
	batch *pgx.Batch
	next  int
}

func (r *pgQueReceiveBatchResults) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, nil }

func (r *pgQueReceiveBatchResults) Query() (pgx.Rows, error) {
	q := r.batch.QueuedQueries[r.next]
	r.next++
	return r.db.Query(r.ctx, q.SQL, q.Arguments...)
}

func (r *pgQueReceiveBatchResults) QueryRow() pgx.Row {
	q := r.batch.QueuedQueries[r.next]
	r.next++
	return r.db.QueryRow(r.ctx, q.SQL, q.Arguments...)
}
func (r *pgQueReceiveBatchResults) Tx() pgx.Tx   { return nil }
func (r *pgQueReceiveBatchResults) Close() error { return nil }

type pgQueParkBatchResults struct{ pgQueClaimBatchResults }

func (r *pgQueParkBatchResults) Exec() (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (r *pgQueParkBatchResults) Query() (pgx.Rows, error) {
	return &pgQueGenerationRows{values: r.queued}, nil
}

type pgQueClaimBatchResults struct {
	claimed  []domain.JobRun
	queued   []pgQueGenerationRow
	err      error
	closeErr error
	queries  int
}

func (r *pgQueClaimBatchResults) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, nil }

func (r *pgQueClaimBatchResults) Query() (pgx.Rows, error) {
	r.queries++
	if r.err != nil {
		return nil, r.err
	}
	if r.queries == 1 {
		return &pgQueClaimedRunRows{values: r.claimed}, nil
	}
	return &pgQueGenerationRows{values: r.queued}, nil
}
func (r *pgQueClaimBatchResults) QueryRow() pgx.Row { return &mockRow{} }
func (r *pgQueClaimBatchResults) Tx() pgx.Tx        { return nil }
func (r *pgQueClaimBatchResults) Close() error      { return r.closeErr }

func pgQueLeaderRow(leader bool) pgx.Row {
	return &mockRow{scanFn: func(dest ...any) error {
		held, ok := dest[0].(*bool)
		if !ok {
			return fmt.Errorf("destination %T is not *bool", dest[0])
		}
		*held = leader
		return nil
	}}
}

func pgQueLeaderQueryRow(context.Context, string, ...any) pgx.Row { return pgQueLeaderRow(true) }

// pgQueLeaderDB opens tx for a background loop that holds its leader lock.
func pgQueLeaderDB(tx *readyMockTx) *mockTxDBTX {
	tx.queryRowFn = pgQueLeaderQueryRow
	return &mockTxDBTX{beginFn: func(context.Context) (pgx.Tx, error) { return tx, nil }}
}

func TestPgQueClaimBatch(t *testing.T) {
	t.Parallel()

	candidate := func(runID string, generation int64) pgQueCandidate {
		return pgQueCandidate{Event: pgQueReadyEvent{RunID: runID, Generation: generation}}
	}
	newQueue := func(db *pgQueClaimDB) *PgQueQueue {
		return NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})
	}

	t.Run("keeps the events of queued runs and drops stale and repeated ones", func(t *testing.T) {
		t.Parallel()

		db := &pgQueClaimDB{claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
			return []domain.JobRun{{ID: "run-claimed", ClaimGeneration: 3}}, []pgQueGenerationRow{
				{runID: "run-waiting", generation: 2},
				{runID: "run-moved-on", generation: 5},
			}, nil
		}}

		result, err := newQueue(db).claimBatch(context.Background(), "ready", []pgQueCandidate{
			candidate("run-claimed", 3),
			candidate("run-waiting", 2),
			candidate("run-waiting", 2),
			candidate("run-moved-on", 4),
			candidate("run-finished", 1),
		}, 10, pgQueClaimFilter{})

		require.NoError(t, err)
		require.Len(t, result.Claimed, 1)
		require.EqualValues(t, 3, result.Claimed[0].ClaimGeneration)
		require.Equal(t, []pgQueCandidate{candidate("run-waiting", 2)}, result.Waiting)
		require.Equal(t, 1, db.batches)
	})

	blockedAndOpen := func() ([]domain.JobRun, []pgQueGenerationRow, error) {
		return []domain.JobRun{{ID: "run-claimed", ClaimGeneration: 1}}, []pgQueGenerationRow{
			{runID: "run-blocked", generation: 1, canBlock: true},
			{runID: "run-open", generation: 1},
		}, nil
	}
	batchOfThree := []pgQueCandidate{candidate("run-claimed", 1), candidate("run-blocked", 1), candidate("run-open", 1)}

	t.Run("RUNS-185 parks the runs a job cannot take in a second batch", func(t *testing.T) {
		t.Parallel()

		db := &pgQueClaimDB{claimFn: blockedAndOpen}

		result, err := newQueue(db).claimBatch(context.Background(), "ready", batchOfThree, 10, pgQueClaimFilter{})

		require.NoError(t, err)
		require.NoError(t, result.ParkErr)
		require.EqualValues(t, 1, result.Parked)
		require.Equal(t, []pgQueCandidate{candidate("run-open", 1)}, result.Waiting)
		require.Equal(t, 2, db.batches)
	})

	t.Run("RUNS-185 a failed park keeps the claim and returns the blocked runs", func(t *testing.T) {
		t.Parallel()

		wantErr := errors.New("park failed")
		db := &pgQueClaimDB{claimFn: blockedAndOpen, parkCloseErr: wantErr}

		result, err := newQueue(db).claimBatch(context.Background(), "ready", batchOfThree, 10, pgQueClaimFilter{})

		require.NoError(t, err)
		require.ErrorIs(t, result.ParkErr, wantErr)
		require.Len(t, result.Claimed, 1)
		require.Zero(t, result.Parked)
		require.Equal(t, []pgQueCandidate{candidate("run-blocked", 1), candidate("run-open", 1)}, result.Waiting)
	})

	t.Run("a failed commit claims nothing", func(t *testing.T) {
		t.Parallel()

		wantErr := errors.New("commit failed")
		db := &pgQueClaimDB{closeErr: wantErr, claimFn: func() ([]domain.JobRun, []pgQueGenerationRow, error) {
			return []domain.JobRun{{ID: "run-1"}}, nil, nil
		}}

		result, err := newQueue(db).claimBatch(context.Background(), "ready", []pgQueCandidate{candidate("run-1", 1)}, 1, pgQueClaimFilter{})

		require.ErrorIs(t, err, wantErr)
		require.Empty(t, result.Claimed)
	})

	t.Run("no room sends nothing", func(t *testing.T) {
		t.Parallel()

		db := &pgQueClaimDB{}
		candidates := []pgQueCandidate{candidate("run-1", 1)}

		result, err := newQueue(db).claimBatch(context.Background(), "ready", candidates, 0, pgQueClaimFilter{})

		require.NoError(t, err)
		require.Equal(t, candidates, result.Waiting)
		require.Zero(t, db.batches)
	})

	t.Run("a database without batches is an error", func(t *testing.T) {
		t.Parallel()

		q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})

		_, err := q.claimBatch(context.Background(), "ready", []pgQueCandidate{candidate("run-1", 1)}, 1, pgQueClaimFilter{})

		require.ErrorContains(t, err, "does not support batches")
	})
}

type pgQueClaimedRunRows struct {
	values []domain.JobRun
	idx    int
}

func (r *pgQueClaimedRunRows) Close() {}

func (r *pgQueClaimedRunRows) Err() error { return nil }

func (r *pgQueClaimedRunRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *pgQueClaimedRunRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *pgQueClaimedRunRows) Next() bool {
	if r.idx >= len(r.values) {
		return false
	}
	r.idx++
	return true
}

func (r *pgQueClaimedRunRows) Scan(dest ...any) error {
	// The claim query appends the kind, a no-budget flag and the queue wait to the run columns;
	// the other run-returning statements scan the plain 45.
	if len(dest) != 45 && len(dest) != 48 {
		return fmt.Errorf("pgQueClaimedRunRows: got %d destinations, want 45 or 48", len(dest))
	}
	run := r.values[r.idx-1]
	now := time.Now()
	assignments := []func() error{
		func() error { return assignStringDest(dest[0], run.ID) },
		func() error { return assignStringDest(dest[1], run.JobID) },
		func() error { return assignStringDest(dest[2], run.ProjectID) },
		func() error { return assignRunStatusDest(dest[3], run.Status) },
		func() error { return assignIntDest(dest[4], max(run.Attempt, 1)) },
		func() error { return assignBytesDest(dest[5], []byte(`{}`)) },
		func() error { return assignBytesDest(dest[6], nil) },
		func() error { return assignBytesDest(dest[7], []byte(`{}`)) },
		func() error { return assignStringPtrDest(dest[8], nil) },
		func() error { return assignFailureReasonDest(dest[9], run.FailureReason) },
		func() error { return assignStringDest(dest[10], "system") },
		func() error { return assignTimePtrDest(dest[11], nil) },
		func() error { return assignTimePtrDest(dest[12], &now) },
		func() error { return assignTimePtrDest(dest[13], nil) },
		func() error { return assignTimePtrDest(dest[14], nil) },
		func() error { return assignTimePtrDest(dest[15], nil) },
		func() error { return assignTimePtrDest(dest[16], nil) },
		func() error { return assignStringPtrDest(dest[17], nil) },
		func() error { return assignIntDest(dest[18], run.Priority) },
		func() error { return assignStringPtrDest(dest[19], nil) },
		func() error { return assignIntDest(dest[20], max(run.JobVersion, 1)) },
		func() error { return assignTimeDest(dest[21], now) },
		func() error { return assignStringPtrDest(dest[22], nil) },
		func() error { return assignBytesDest(dest[23], nil) },
		func() error { return assignBoolDest(dest[24], run.DebugMode) },
		func() error { return assignStringPtrDest(dest[25], nil) },
		func() error { return assignIntDest(dest[26], run.LineageDepth) },
		func() error { return assignBytesDest(dest[27], []byte(`{}`)) },
		func() error { return assignStringPtrDest(dest[28], nil) },
		func() error { return assignStringPtrDest(dest[29], nil) },
		func() error { return assignStringPtrDest(dest[30], nil) },
		func() error { return assignStringPtrDest(dest[31], nil) },
		func() error { return assignStringPtrDest(dest[32], new(string(domain.ExecutionModeHTTP))) },
		func() error { return assignBoolDest(dest[33], false) },
		func() error { return assignStringPtrDest(dest[34], nil) },
		func() error { return assignIntDest(dest[35], run.MaxAttempts) },
		func() error { return assignTimePtrDest(dest[36], run.DeadlineAt) },
		func() error { return assignIntDest(dest[37], run.TimeoutSecsOverride) },
		func() error { return assignTimePtrDest(dest[38], run.RetryingSince) },
		func() error { return assignBytesDest(dest[39], nil) },
		func() error { return assignBytesDest(dest[40], nil) },
		func() error { return assignBytesDest(dest[41], nil) },
		func() error { return assignStringPtrDest(dest[42], lo.EmptyableToPtr(run.ScheduleID)) },
		func() error { return assignStringPtrDest(dest[43], lo.EmptyableToPtr(run.ScheduleName)) },
		func() error {
			generation, ok := dest[44].(*int64)
			if !ok {
				return fmt.Errorf("destination %T is not *int64", dest[44])
			}
			*generation = max(run.ClaimGeneration, 1)
			return nil
		},
	}
	if len(dest) == 48 {
		assignments = append(assignments,
			func() error {
				kind, ok := dest[45].(*domain.RunKind)
				if !ok {
					return fmt.Errorf("destination %T is not *domain.RunKind", dest[45])
				}
				*kind = run.Kind
				return nil
			},
			func() error { return assignBoolDest(dest[46], run.NoCostBudget) },
			func() error {
				wait, ok := dest[47].(*time.Duration)
				if !ok {
					return fmt.Errorf("destination %T is not *time.Duration", dest[47])
				}
				*wait = run.QueueWait
				return nil
			},
		)
	}
	for _, assign := range assignments {
		if err := assign(); err != nil {
			return err
		}
	}
	return nil
}

func (r *pgQueClaimedRunRows) Values() ([]any, error) { return nil, nil }

func (r *pgQueClaimedRunRows) TypeMap() *pgtype.Map { return nil }

func (r *pgQueClaimedRunRows) RawValues() [][]byte { return nil }

func (r *pgQueClaimedRunRows) Conn() *pgx.Conn { return nil }

func assignStringDest(dest any, value string) error {
	ptr, ok := dest.(*string)
	if !ok {
		return fmt.Errorf("destination %T is not *string", dest)
	}
	*ptr = value
	return nil
}

func assignRunStatusDest(dest any, value domain.RunStateName) error {
	ptr, ok := dest.(*domain.RunStateName)
	if !ok {
		return fmt.Errorf("destination %T is not *domain.RunStateName", dest)
	}
	*ptr = value
	return nil
}

func assignFailureReasonDest(dest any, value domain.FailureReason) error {
	ptr, ok := dest.(*domain.FailureReason)
	if !ok {
		return fmt.Errorf("destination %T is not *domain.FailureReason", dest)
	}
	*ptr = value
	return nil
}

func assignIntDest(dest any, value int) error {
	ptr, ok := dest.(*int)
	if !ok {
		return fmt.Errorf("destination %T is not *int", dest)
	}
	*ptr = value
	return nil
}

func assignBytesDest(dest any, value []byte) error {
	ptr, ok := dest.(*[]byte)
	if !ok {
		return fmt.Errorf("destination %T is not *[]byte", dest)
	}
	*ptr = value
	return nil
}

func assignStringPtrDest(dest any, value *string) error {
	ptr, ok := dest.(**string)
	if !ok {
		return fmt.Errorf("destination %T is not **string", dest)
	}
	*ptr = value
	return nil
}

func assignTimePtrDest(dest any, value *time.Time) error {
	ptr, ok := dest.(**time.Time)
	if !ok {
		return fmt.Errorf("destination %T is not **time.Time", dest)
	}
	*ptr = value
	return nil
}

// assignInsertedState stands in for the database in a run insert: it gives the run the state the
// statement would, from the arguments it was sent. A run that follows its schedule is scheduled
// while its scheduled time is ahead of the clock and queued when it is not; any other run keeps
// the state it named.
func assignInsertedState(dest, args []any) {
	const stateDest = 7
	if len(dest) <= stateDest || len(args) <= runScheduledAtArg {
		return
	}
	state, ok := dest[stateDest].(*domain.RunStateName)
	if !ok {
		return
	}
	named, _ := args[runStateArg].(string)
	follows, _ := args[runFollowsScheduleArg].(bool)
	scheduledAt, _ := args[runScheduledAtArg].(*time.Time)
	*state = insertedState(named, follows, scheduledAt)
}

func insertedState(named string, follows bool, scheduledAt *time.Time) domain.RunStateName {
	switch {
	case !follows:
		return domain.RunStateName(named)
	case scheduledAt != nil && scheduledAt.After(time.Now()):
		return domain.RunStateScheduled
	default:
		return domain.RunStateQueued
	}
}

func assignTimeDest(dest any, value time.Time) error {
	ptr, ok := dest.(*time.Time)
	if !ok {
		return fmt.Errorf("destination %T is not *time.Time", dest)
	}
	*ptr = value
	return nil
}

func assignBoolDest(dest any, value bool) error {
	ptr, ok := dest.(*bool)
	if !ok {
		return fmt.Errorf("destination %T is not *bool", dest)
	}
	*ptr = value
	return nil
}

type pgQueGenerationRows struct {
	values []pgQueGenerationRow
	idx    int
}

func (r *pgQueGenerationRows) Close() {}

func (r *pgQueGenerationRows) Err() error { return nil }

func (r *pgQueGenerationRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *pgQueGenerationRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *pgQueGenerationRows) Next() bool {
	if r.idx >= len(r.values) {
		return false
	}
	r.idx++
	return true
}

func (r *pgQueGenerationRows) Scan(dest ...any) error {
	if len(dest) != 2 && len(dest) != 4 {
		return errors.New("pgQueGenerationRows: expected two or four destinations")
	}
	runID, ok := dest[0].(*string)
	if !ok {
		return errors.New("pgQueGenerationRows: run id destination is not *string")
	}
	generation, ok := dest[1].(*int64)
	if !ok {
		return errors.New("pgQueGenerationRows: generation destination is not *int64")
	}
	row := r.values[r.idx-1]
	*runID = row.runID
	*generation = row.generation
	if len(dest) == 4 {
		canBlock, ok := dest[3].(*bool)
		if !ok {
			return errors.New("pgQueGenerationRows: can block destination is not *bool")
		}
		*canBlock = row.canBlock
	}
	return nil
}

func (r *pgQueGenerationRows) Values() ([]any, error) { return nil, nil }

func (r *pgQueGenerationRows) TypeMap() *pgtype.Map { return nil }

func (r *pgQueGenerationRows) RawValues() [][]byte { return nil }

func (r *pgQueGenerationRows) Conn() *pgx.Conn { return nil }

type pgQueReconcileReadyRows struct {
	values []domain.JobRun
	idx    int
}

func (r *pgQueReconcileReadyRows) Close() {}

func (r *pgQueReconcileReadyRows) Err() error { return nil }

func (r *pgQueReconcileReadyRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *pgQueReconcileReadyRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *pgQueReconcileReadyRows) Next() bool {
	if r.idx >= len(r.values) {
		return false
	}
	r.idx++
	return true
}

func (r *pgQueReconcileReadyRows) Scan(dest ...any) error {
	if len(dest) != 8 {
		return errors.New("pgQueReconcileReadyRows: expected eight destinations")
	}
	run := r.values[r.idx-1]
	assignments := []func() error{
		func() error { return assignStringDest(dest[0], run.ID) },
		func() error { return assignStringDest(dest[1], run.JobID) },
		func() error { return assignStringDest(dest[2], run.ProjectID) },
		func() error { return assignRunStatusDest(dest[3], run.Status) },
		func() error { return assignIntDest(dest[4], run.Attempt) },
		func() error { return assignIntDest(dest[5], run.Priority) },
		func() error { return assignExecutionModeDest(dest[6], run.ExecutionMode) },
		func() error { return assignStringDest(dest[7], run.QueueName) },
	}
	for _, assign := range assignments {
		if err := assign(); err != nil {
			return err
		}
	}
	return nil
}

func (r *pgQueReconcileReadyRows) Values() ([]any, error) { return nil, nil }

func (r *pgQueReconcileReadyRows) TypeMap() *pgtype.Map { return nil }

func (r *pgQueReconcileReadyRows) RawValues() [][]byte { return nil }

func (r *pgQueReconcileReadyRows) Conn() *pgx.Conn { return nil }

func assignExecutionModeDest(dest any, value domain.ExecutionMode) error {
	ptr, ok := dest.(*domain.ExecutionMode)
	if !ok {
		return fmt.Errorf("destination %T is not *domain.ExecutionMode", dest)
	}
	*ptr = value
	return nil
}

type readyMockTx struct {
	queryFn       func(context.Context, string, ...any) (pgx.Rows, error)
	execFn        func(context.Context, string, ...any) (pgconn.CommandTag, error)
	queryRowFn    func(context.Context, string, ...any) pgx.Row
	commitErr     error
	rollbackErr   error
	commitCalls   int
	rollbackCalls int
}

func (m *readyMockTx) Begin(context.Context) (pgx.Tx, error) { return nil, errors.New("nested") }

func (m *readyMockTx) Commit(context.Context) error {
	m.commitCalls++
	return m.commitErr
}

func (m *readyMockTx) Rollback(context.Context) error {
	m.rollbackCalls++
	return m.rollbackErr
}

func (m *readyMockTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

func (m *readyMockTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }

func (m *readyMockTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }

func (m *readyMockTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, nil
}

func (m *readyMockTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if m.execFn != nil {
		return m.execFn(ctx, sql, args...)
	}
	return pgconn.CommandTag{}, nil
}

func (m *readyMockTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if m.queryFn != nil {
		return m.queryFn(ctx, sql, args...)
	}
	return routeErrorRows{}, nil
}

func (m *readyMockTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if m.queryRowFn != nil {
		return m.queryRowFn(ctx, sql, args...)
	}
	return &mockRow{}
}

func (m *readyMockTx) Conn() *pgx.Conn { return nil }

func assertPgQueReadyEvent(t *testing.T, payload string, want pgQueReadyEvent) {
	t.Helper()

	var got pgQueReadyEvent
	require.NoError(t, json.
		Unmarshal([]byte(
			payload),
			&got))
	require.Equal(t, want, got)
}

// TestPgQueActiveBatchReadsConsumerLagOncePerInterval pins that the lag read that follows a batch
// with events feeds only a gauge: it is paid once per pgQueLagProbeInterval, not once per batch.
func TestPgQueActiveBatchReadsConsumerLagOncePerInterval(t *testing.T) {
	t.Parallel()

	var lagReads int
	db := &mockDBTX{
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &pgQueMessageRows{values: []pgQueMessage{{ID: 1, BatchID: 9, Payload: "{}"}}}, nil
		},
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			lagReads++
			return &mockRow{scanFn: func(dest ...any) error {
				lag, ok := dest[0].(*int64)
				require.True(t, ok)
				*lag = 3
				return nil
			}}
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{TickInterval: time.Hour})
	state := q.routeState("route-lag")

	for range 3 {
		state.activeBatch = nil
		batch, err := q.receiveNextBatch(context.Background(), state, "queue-lag")
		require.NoError(t, err)
		require.Equal(t, int64(9), batch.BatchID)
	}
	require.Equal(t, 1, lagReads, "three batches inside one interval read the lag once")

	state.lastLagProbe = time.Now().Add(-2 * pgQueLagProbeInterval)
	state.activeBatch = nil
	_, err := q.receiveNextBatch(context.Background(), state, "queue-lag")
	require.NoError(t, err)
	require.Equal(t, 2, lagReads, "a batch after the interval reads the lag again")
}

// TestPgQueForceTickIsOneStatement pins that a forced tick is a single round trip: the force and
// the ticker run inside queue_force_tick.
func TestPgQueForceTickIsOneStatement(t *testing.T) {
	t.Parallel()

	var statements []string
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			statements = append(statements, sql)
			return pgconn.CommandTag{}, nil
		},
	}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{TickInterval: time.Hour})

	require.NoError(t, q.forceTickQueue(context.Background(), "queue-force"))
	require.Len(t, statements, 1)
	require.Contains(t, statements[0], "queue_force_tick")
}
