package workflow

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestWorkflowStepsVersionKeyString(t *testing.T) {
	t.Parallel()

	got := workflowStepsVersionKeyString(workflowStepsVersionKey{WorkflowID: "wf-1", Version: 42})
	require.Equal(t, "wf-1\x0042", got)
}

func BenchmarkWorkflowStepsVersionKeyString(b *testing.B) {
	key := workflowStepsVersionKey{WorkflowID: "wf-definition-cache-key", Version: 1_234_567}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		out := workflowStepsVersionKeyString(key)
		if out == "" {
			b.Fatal("workflowStepsVersionKeyString() returned empty key")
		}
	}
}

func TestWorkflowDefinitionCache_EngineCachesAndClonesSteps(t *testing.T) {
	t.Parallel()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var calls atomic.Int32
	steps := []domain.WorkflowStep{{
		ID:                    "step-1",
		StepRef:               "first",
		DependsOn:             []string{"root"},
		Condition:             []byte(`{"if":true}`),
		Payload:               []byte(`{"payload":true}`),
		ApprovalApprovers:     []string{"user-1"},
		StageNotifications:    []byte(`{"notify":true}`),
		TimeoutSecsOverride:   30,
		RetryMaxAttempts:      2,
		RetryInitialDelaySecs: 1,
	}}
	engine := NewWorkflowEngine(&mockEngineStore{
		listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			calls.Add(1)
			return steps, nil
		},
	}, &mockEngineQueue{}, slog.Default()).WithDefinitionCache(NewDefinitionCache(WorkflowDefinitionCacheConfig{
		Redis:      rdb,
		VersionTTL: time.Minute,
	}))

	got, err := engine.listStepsByWorkflowVersion(t.Context(), testProjectID, "wf-1", 7)
	require.NoError(t,
		err)

	got[0].DependsOn[0] = "poisoned"
	got[0].Condition[0] = '['
	got[0].Payload[0] = '['
	got[0].ApprovalApprovers[0] = "poisoned"
	got[0].StageNotifications[0] = '['

	got, err = engine.listStepsByWorkflowVersion(t.Context(), testProjectID, "wf-1", 7)
	require.NoError(t,
		err)
	require.EqualValues(t, 1,
		calls.Load())
	require.Equal(t, "root", got[0].DependsOn[0])
	require.Equal(t, "user-1", got[0].ApprovalApprovers[0])

	byteFieldsWereCloned := string(got[0].Condition) == `{"if":true}` &&
		string(got[0].Payload) == `{"payload":true}` &&
		string(got[0].StageNotifications) == `{"notify":true}`
	require.True(t, byteFieldsWereCloned)
}

func TestWorkflowDefinitionCache_CallbackUsesSharedRedisL2(t *testing.T) {
	t.Parallel()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	seed := NewWorkflowEngine(&mockEngineStore{
		listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{ID: "step-1", StepRef: "first", DependsOn: []string{"root"}}}, nil
		},
	}, &mockEngineQueue{}, slog.Default()).WithDefinitionCache(NewDefinitionCache(WorkflowDefinitionCacheConfig{
		Redis:      rdb,
		VersionTTL: time.Minute,
	}))
	if _, err := seed.listStepsByWorkflowVersion(t.Context(), testProjectID, "wf-shared", 3); err != nil {
		require.Failf(t, "test failure",

			"seed listStepsByWorkflowVersion() error = %v", err)
	}

	var callbackStoreCalls atomic.Int32
	cb := NewStepCallback(&mockCallbackStore{
		listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			callbackStoreCalls.Add(1)
			return nil, errors.New("store should not be called on L2 hit")
		},
	}, seed, slog.Default()).WithDefinitionCache(NewDefinitionCache(WorkflowDefinitionCacheConfig{
		Redis:      rdb,
		VersionTTL: time.Minute,
	}))

	got, err := cb.loadStepDefinitions(t.Context(), &domain.WorkflowRun{
		ProjectID:       "proj-1",
		ID:              "run-1",
		WorkflowID:      "wf-shared",
		WorkflowVersion: 3,
	})
	require.NoError(t,
		err)
	require.EqualValues(t, 0,
		callbackStoreCalls.
			Load())
	require.False(t, len(got) !=
		1 || got[0].
		StepRef != "first" ||
		got[0].DependsOn[0] != "root")
}

// A process has an engine and a callback for each of its database paths. A version never
// changes, so one cache serves them all and holds each version once.
func TestWorkflowDefinitionCacheIsOnePerProcess(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-183 a version one path read is not read again by another", func(t *testing.T) {
		t.Parallel()
		var reads atomic.Int32
		list := func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			reads.Add(1)
			return []domain.WorkflowStep{{ID: "step-1", StepRef: "first"}}, nil
		}
		// No Redis, so nothing but the in-process cache can answer the second read.
		cache := NewDefinitionCache(WorkflowDefinitionCacheConfig{VersionTTL: time.Minute})
		api := NewWorkflowEngine(&mockEngineStore{listStepsByWorkflowVerFn: list}, &mockEngineQueue{}, slog.Default()).
			WithDefinitionCache(cache)
		dispatch := NewWorkflowEngine(&mockEngineStore{listStepsByWorkflowVerFn: list}, &mockEngineQueue{}, slog.Default()).
			WithDefinitionCache(cache)
		callback := NewStepCallback(&mockCallbackStore{listStepsByWorkflowVerFn: list}, dispatch, slog.Default()).
			WithDefinitionCache(cache)

		_, err := api.listStepsByWorkflowVersion(t.Context(), testProjectID, "wf-1", 1)
		require.NoError(t, err)
		_, err = dispatch.listStepsByWorkflowVersion(t.Context(), testProjectID, "wf-1", 1)
		require.NoError(t, err)
		_, err = callback.loadStepDefinitions(t.Context(), &domain.WorkflowRun{ProjectID: "proj-1", ID: "run-1", WorkflowID: "wf-1", WorkflowVersion: 1})
		require.NoError(t, err)

		require.EqualValues(t, 1, reads.Load())
	})
}

// BenchmarkDefinitionCacheAcrossPaths reads one new version through the engine and callback
// of each of the three database paths, with a cache each and with one for the process.
// reads/op counts the database reads that version costs.
func BenchmarkDefinitionCacheAcrossPaths(b *testing.B) {
	const consumers = 6
	steps := make([]domain.WorkflowStep, 20)
	for i := range steps {
		steps[i] = domain.WorkflowStep{ID: "step", StepRef: "ref", DependsOn: []string{"root"}, Payload: []byte(`{"k":1}`)}
	}
	cfg := WorkflowDefinitionCacheConfig{VersionTTL: time.Minute}

	for _, bench := range []struct {
		name   string
		shared bool
	}{{name: "cache_each"}, {name: "one_cache", shared: true}} {
		b.Run(bench.name, func(b *testing.B) {
			var reads atomic.Int64
			store := &mockEngineStore{listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
				reads.Add(1)
				return steps, nil
			}}
			one := NewDefinitionCache(cfg)
			engines := make([]*WorkflowEngine, consumers)
			for i := range engines {
				cache := one
				if !bench.shared {
					cache = NewDefinitionCache(cfg)
				}
				engines[i] = NewWorkflowEngine(store, &mockEngineQueue{}, slog.Default()).WithDefinitionCache(cache)
			}

			version := 0
			b.ReportAllocs()
			for b.Loop() {
				version++
				for _, engine := range engines {
					if _, err := engine.listStepsByWorkflowVersion(b.Context(), testProjectID, "wf-bench", version); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(reads.Load())/float64(b.N), "reads/op")
		})
	}
}
