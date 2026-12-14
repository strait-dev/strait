package pipelines

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestPipelineConditions(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-036 step_status on a step that is not in the run names the missing step", func(t *testing.T) {
		t.Parallel()
		cond := json.RawMessage(`{"type":"step_status","step_ref":"ghost","status":"completed"}`)

		_, err := EvaluateCondition(cond, map[string]domain.StepRunStatus{"a": domain.StepCompleted})

		require.Error(t, err)
		assert.Contains(t, err.Error(), `step "ghost" not found`)
	})

	t.Run("PIPE-038 a regex pattern and input exactly at the limit evaluate, one over fail", func(t *testing.T) {
		t.Parallel()
		statuses := map[string]domain.StepRunStatus{}

		okPattern := strings.Repeat("a", maxRegexPatternLen)
		ok, err := EvaluateCondition(json.RawMessage(`{"type":"regex","left":"aaa","right":"`+okPattern+`"}`), statuses)
		require.NoError(t, err, "pattern at the limit")
		assert.False(t, ok)

		atInput := strings.Repeat("a", maxRegexInputLen)
		ok, err = EvaluateCondition(json.RawMessage(`{"type":"regex","left":"`+atInput+`","right":"^a+$"}`), statuses)
		require.NoError(t, err, "input at the limit")
		assert.True(t, ok)

		overPattern := strings.Repeat("a", maxRegexPatternLen+1)
		_, err = EvaluateCondition(json.RawMessage(`{"type":"regex","left":"aaa","right":"`+overPattern+`"}`), statuses)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds maximum length")

		overInput := strings.Repeat("a", maxRegexInputLen+1)
		_, err = EvaluateCondition(json.RawMessage(`{"type":"regex","left":"`+overInput+`","right":"^a+$"}`), statuses)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds maximum length")
	})
}

func TestPipelineTrigger(t *testing.T) {
	t.Parallel()

	newStore := func(running, limit int) *mockEngineStore {
		return &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1, MaxConcurrentRuns: limit}, nil
			},
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
			},
			countRunningPipelineRunsFn: func(context.Context, string) (int, error) { return running, nil },
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-1"
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
		}
	}

	t.Run("PIPE-058 a trigger one below max_concurrent_runs is accepted and at the limit is rejected", func(t *testing.T) {
		t.Parallel()

		engine := NewPipelineEngine(newStore(1, 2), &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "run-a"
			return nil
		}}, slog.Default())
		run, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, domain.TriggerPipeline, nil, nil)
		require.NoError(t, err, "one run below the limit")
		require.NotNil(t, run)
		assert.Equal(t, "wr-1", run.ID)

		engine = NewPipelineEngine(newStore(2, 2), &mockEngineQueue{}, slog.Default())
		run, err = engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, domain.TriggerPipeline, nil, nil)
		require.Error(t, err, "at the limit")
		assert.Nil(t, run)
		assert.Contains(t, err.Error(), "max concurrent runs (2)")
	})

	t.Run("S3 TRIG-042 the run is written with the limit its trigger is held to", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name        string
			triggeredBy string
			skip        bool
			maxRuns     int
			want        int
		}{
			{name: "no limit", triggeredBy: domain.TriggerManual},
			{name: "max_concurrent_runs", triggeredBy: domain.TriggerManual, maxRuns: 2, want: 2},
			{name: "skip_if_running on a schedule", triggeredBy: domain.TriggerCron, skip: true, maxRuns: 2, want: 1},
			{name: "skip_if_running by hand", triggeredBy: domain.TriggerManual, skip: true},
		}
		for _, tc := range cases {
			st := newStore(0, tc.maxRuns)
			st.getPipelineFn = func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{
					ID: id, ProjectID: "proj-1", Enabled: true, Version: 1,
					MaxConcurrentRuns: tc.maxRuns, SkipIfRunning: tc.skip,
				}, nil
			}
			got := -1
			st.onRunLimit = func(maxRunning int) { got = maxRunning }
			engine := NewPipelineEngine(st, &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				run.ID = "run-a"
				return nil
			}}, slog.Default())

			_, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, tc.triggeredBy, nil, nil)

			require.NoError(t, err, tc.name)
			assert.Equal(t, tc.want, got, tc.name)
		}
	})
}

func TestPipelineStepStart(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-071 a queue that refuses the job leaves the step unstarted and names it", func(t *testing.T) {
		t.Parallel()
		markedRunning := false
		ms := &mockEngineStore{
			updateStepRunStatusFn: func(_ context.Context, _ string, status domain.StepRunStatus, _ map[string]any) error {
				if status == domain.StepRunning {
					markedRunning = true
				}
				return nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(context.Context, *domain.JobRun) error {
			return errors.New("queue is down")
		}}
		engine := NewPipelineEngine(ms, mq, slog.Default())
		stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "charge", Status: domain.StepPending}
		step := &domain.PipelineStep{StepRef: "charge", JobID: "job-1"}
		wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}

		err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "enqueue step job run")
		assert.False(t, markedRunning, "no orphan running step without a job run")
		assert.Equal(t, domain.StepPending, stepRun.Status)
	})

	t.Run("PIPE-103 an event key of 512 characters is accepted, 513 and a control character are rejected", func(t *testing.T) {
		t.Parallel()
		start := func(key string) (*domain.EventTrigger, bool, error) {
			var trigger *domain.EventTrigger
			stepWaiting := false
			ms := &mockEngineStore{
				createEventTriggerFn: func(_ context.Context, tr *domain.EventTrigger) error {
					trigger = tr
					return nil
				},
				updateStepRunStatusFn: func(_ context.Context, _ string, status domain.StepRunStatus, _ map[string]any) error {
					stepWaiting = status == domain.StepWaiting
					return nil
				},
			}
			engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
			step := &domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: key}
			wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}
			stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait"}
			err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
			return trigger, stepWaiting, err
		}

		trigger, waiting, err := start(strings.Repeat("k", 512))
		require.NoError(t, err)
		require.NotNil(t, trigger)
		assert.Len(t, trigger.EventKey, 512)
		assert.True(t, waiting)

		for name, key := range map[string]string{
			"513 characters":    strings.Repeat("k", 513),
			"control character": "bad\x07key",
		} {
			trigger, waiting, err = start(key)
			require.Error(t, err, name)
			assert.Nil(t, trigger, name)
			assert.False(t, waiting, "%s: the step is not left waiting", name)
		}
	})

	t.Run("PIPE-104 a wait with no timeout gets the default and one over the maximum is cut", func(t *testing.T) {
		t.Parallel()
		timeoutFor := func(secs int) int {
			var trigger *domain.EventTrigger
			ms := &mockEngineStore{createEventTriggerFn: func(_ context.Context, tr *domain.EventTrigger) error {
				trigger = tr
				return nil
			}}
			engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
			step := &domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "k", EventTimeoutSecs: secs}
			wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}
			stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait"}
			require.NoError(t, engine.startStep(context.Background(), stepRun, step, wfRun, nil))
			require.NotNil(t, trigger)
			return trigger.TimeoutSecs
		}

		assert.Equal(t, 3600, timeoutFor(0), "default is 3,600 s")
		assert.Equal(t, 2592000, timeoutFor(2592000), "exactly the maximum is kept")
		assert.Equal(t, 2592000, timeoutFor(2592001), "one second over is cut to the maximum")
		assert.Equal(t, 2592000, timeoutFor(99999999))
	})
}

func TestPipelineStepStates(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-092 a step has seven states and only four of them are final", func(t *testing.T) {
		t.Parallel()
		all := []domain.StepRunStatus{
			domain.StepPending, domain.StepWaiting, domain.StepRunning,
			domain.StepCompleted, domain.StepFailed, domain.StepSkipped, domain.StepCanceled,
		}
		final := map[domain.StepRunStatus]bool{
			domain.StepCompleted: true, domain.StepFailed: true, domain.StepSkipped: true, domain.StepCanceled: true,
		}
		for _, s := range all {
			assert.Equal(t, final[s], s.IsTerminal(), string(s))
		}
		assert.True(t, isPendingOrWaitingStepStatus(domain.StepPending))
		assert.True(t, isPendingOrWaitingStepStatus(domain.StepWaiting))
		assert.False(t, isPendingOrWaitingStepStatus(domain.StepRunning))
		assert.False(t, isPendingOrWaitingStepStatus(domain.StepSkipped))
		assert.False(t, isPendingOrWaitingStepStatus(domain.StepCanceled))
	})
}

func TestPipelineHiddenOutput(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-082 a step output is stored and never reaches logs, audit events, or stage notifications", func(t *testing.T) {
		t.Parallel()
		const secret = "hunter2-sentinel-value"
		output := json.RawMessage(`{"token":"` + secret + `","ok":true}`)

		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

		var storedOutput json.RawMessage
		var audit [][]byte
		ms := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(context.Context, string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, fields map[string]any) error {
				if out, ok := fields["output"].(json.RawMessage); ok {
					storedOutput = out
				}
				return nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "s1", StepRef: "s1"}}, nil
			},
			createAuditEventFn: func(_ context.Context, ev *domain.AuditEvent) error {
				audit = append(audit, ev.Details)
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, logger), logger)

		require.NoError(t, cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
			ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted, Result: output,
		}))

		assert.JSONEq(t, string(output), string(storedOutput), "the output is stored in full")
		assert.NotContains(t, logs.String(), secret, "logs never hold the output")
		for _, a := range audit {
			assert.NotContains(t, string(a), secret, "audit rows never hold the output")
		}

		// The stage notification payload is built from ids and the status only.
		payload, err := marshalStageNotificationPayload("wf-1", "wr-1", "s1", "sr-1", string(domain.StepCompleted), time.Now())
		require.NoError(t, err)
		assert.NotContains(t, string(payload), secret)
		assert.NotContains(t, string(payload), "output")
	})
}

func TestPipelineSimulation(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-171 sandbox mode gives the dry run plan and reports its own mode", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{StepRef: "a", StepType: "job", ExpectedDurationSecs: 10, JobID: "job-a"},
			{StepRef: "b", StepType: "job", DependsOn: []string{"a"}, ExpectedDurationSecs: 20, JobID: "job-b"},
		}
		costs := map[string]int64{"job-a": 5, "job-b": 7}

		dry, err := SimulatePipeline(steps, &SimulateRequest{Mode: SimModeDryRun}, costs)
		require.NoError(t, err)
		sandbox, err := SimulatePipeline(steps, &SimulateRequest{Mode: SimModeSandbox}, costs)
		require.NoError(t, err)

		assert.Equal(t, SimModeSandbox, sandbox.Mode)
		assert.Equal(t, SimModeDryRun, dry.Mode)
		sandbox.Mode = dry.Mode
		assert.Equal(t, dry, sandbox, "sandbox is an alias of dry_run: same plan, graph, duration, and cost")
		assert.Empty(t, sandbox.FailurePaths, "nothing is injected and nothing is called")
	})
}

func TestPipelineDefinitionCache(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-183 a second read hits the cache, callers cannot change the cached steps, and a second layer is shared", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		cacheCfg := PipelineDefinitionCacheConfig{Redis: rdb, VersionTTL: time.Minute}

		var storeReads atomic.Int32
		steps := []domain.PipelineStep{{ID: "s1", StepRef: "a", DependsOn: []string{"root"}, Payload: []byte(`{"k":1}`)}}
		engine := NewPipelineEngine(&mockEngineStore{
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				storeReads.Add(1)
				return steps, nil
			},
		}, &mockEngineQueue{}, slog.Default()).WithDefinitionCache(NewDefinitionCache(cacheCfg))

		first, err := engine.listStepsByPipelineVersion(t.Context(), testProjectID, "wf-1", 2)
		require.NoError(t, err)
		first[0].DependsOn[0] = "poisoned"
		first[0].Payload[0] = '['
		second, err := engine.listStepsByPipelineVersion(t.Context(), testProjectID, "wf-1", 2)
		require.NoError(t, err)

		assert.EqualValues(t, 1, storeReads.Load(), "the second read is served from the cache")
		assert.Equal(t, []string{"root"}, second[0].DependsOn, "a caller change does not reach the cached steps")
		assert.JSONEq(t, `{"k":1}`, string(second[0].Payload))

		var otherReads atomic.Int32
		other := NewPipelineEngine(&mockEngineStore{
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				otherReads.Add(1)
				return nil, errors.New("must be served by the shared layer")
			},
		}, &mockEngineQueue{}, slog.Default()).WithDefinitionCache(NewDefinitionCache(cacheCfg))
		shared, err := other.listStepsByPipelineVersion(t.Context(), testProjectID, "wf-1", 2)
		require.NoError(t, err)
		assert.Zero(t, otherReads.Load(), "another process reads the version through the shared layer")
		assert.Equal(t, "a", shared[0].StepRef)
	})
}
