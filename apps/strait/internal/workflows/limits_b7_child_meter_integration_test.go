//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/usage"
	"strait/internal/workflows"
)

// meteredTimers are the timers of workflow waits as the server builds them, with limits as USAGE_LIMITS gives them.
func (c *childQuota) meteredTimers(t *testing.T, limits string, mode usage.Mode) *workflows.WaitTimers {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: c.pool, Limits: parsed, Mode: mode})
	require.NoError(t, err)
	return workflows.NewWaitTimers(c.q, nil, nil).
		AdmitChildren(runs.Admission{Store: c.q}.AdmitChild(runs.TxProjectQuotas)).
		CountChildren(queue.UsageChildMeter(svc))
}

// fireOnce fires the due timers of workflow waits in one batch.
func (c *childQuota) fireOnce(t *testing.T, timers *workflows.WaitTimers) {
	t.Helper()
	_, err := timers.FireTaken(context.Background(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
		return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
	})
	require.NoError(t, err)
}

// counted is what the runs meter of the project holds.
func (c *childQuota) counted(t *testing.T) int64 {
	t.Helper()
	var counted int64
	require.NoError(t, c.pool.QueryRow(t.Context(),
		`SELECT COALESCE(sum(amount), 0)::bigint FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`, c.project).Scan(&counted))
	return counted
}

// The child of an invoke is a run like any other: it counts once on the runs meter, which the run limits of a
// project read. The timers are built as the server builds them.
func TestLimits_TheChildOfAnInvokeCountsOnTheRunsMeter(t *testing.T) {
	t.Parallel()
	c := newChildQuota(t, "child-meter")
	parent := c.parent(t)
	c.invoke(t, parent, time.Hour)

	timers := c.meteredTimers(t, `{}`, usage.ModeEnforce)
	c.fireOnce(t, timers)
	require.Equal(t, 1, c.children(t, parent), "the child started")
	assert.EqualValues(t, 1, c.counted(t))

	// The timer that fires again finds the child and counts nothing.
	_, err := c.pool.Exec(t.Context(), `
		INSERT INTO timers (kind, subject_id, project_id, fire_at)
		SELECT 'workflow_invoke', id::text, project_id, now() - interval '1 second' FROM workflow_run_waits WHERE run_id = $1`, parent)
	require.NoError(t, err)
	c.fireOnce(t, timers)
	assert.Equal(t, 1, c.children(t, parent))
	assert.EqualValues(t, 1, c.counted(t), "a child counts once")
}

// At the daily or monthly run limit an invoke fails at once with an error the code can catch, while children that
// still fit start. Nothing past the limit starts or is counted.
func TestIntegration_WFL300_AnInvokePastTheRunLimitOfTheDayOrMonthFailsAtOnce(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"runs_per_day", "runs_per_month"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			c := newChildQuota(t, "child-"+key)
			parents := []string{c.parent(t), c.parent(t), c.parent(t)}
			for _, parent := range parents {
				c.invoke(t, parent, time.Hour)
			}
			timers := c.meteredTimers(t, fmt.Sprintf(`{"default":{%q:2}}`, key), usage.ModeEnforce)
			c.fireOnce(t, timers)

			started := 0
			for _, parent := range parents {
				row := c.decisionOf(t, parent, "mail")
				if c.children(t, parent) == 1 {
					started++
					assert.Equal(t, store.StepStateWaiting, row.State, "the step waits for its child")
					continue
				}
				require.Equal(t, store.StepStateFailed, row.State)
				var stepErr workflows.StepError
				require.NoError(t, json.Unmarshal(row.Error, &stepErr))
				assert.Equal(t, store.ErrorTypeQuotaExceeded, stepErr.Type)
				assert.Contains(t, stepErr.Message, key)
				_, again := c.invokeTimer(t, parent)
				assert.False(t, again, "a refused child is not tried again")
			}
			assert.Equal(t, 2, started, "the children that fit start")
			assert.EqualValues(t, 2, c.counted(t), "only children that started count")

			// At the limit the next invoke starts nothing.
			late := c.parent(t)
			c.invoke(t, late, time.Hour)
			c.fireOnce(t, timers)
			assert.Equal(t, store.StepStateFailed, c.decisionOf(t, late, "mail").State)
			assert.Zero(t, c.children(t, late))
			assert.EqualValues(t, 2, c.counted(t))
		})
	}
}

// A limit that only warns starts the child and counts it.
func TestIntegration_WFL301_AnInvokePastALimitThatWarnsStartsItsChild(t *testing.T) {
	t.Parallel()
	c := newChildQuota(t, "child-limit-warn")
	parents := []string{c.parent(t), c.parent(t)}
	for _, parent := range parents {
		c.invoke(t, parent, time.Hour)
	}
	c.fireOnce(t, c.meteredTimers(t, `{"default":{"runs_per_day":1}}`, usage.ModeWarn))
	for _, parent := range parents {
		assert.Equal(t, 1, c.children(t, parent))
	}
	assert.EqualValues(t, 2, c.counted(t))
}

// A child that waits at a run quota counts nothing until it starts.
func TestIntegration_WFL302_AChildThatWaitsAtARunQuotaCountsOnlyWhenItStarts(t *testing.T) {
	t.Parallel()
	c := newChildQuota(t, "child-quota-meter")
	_, err := c.pool.Exec(t.Context(), `UPDATE project_settings SET max_queued_runs = 1 WHERE project_id = $1`, c.project)
	require.NoError(t, err)
	parent := c.parent(t)
	filler := c.queuedJobRun(t, c.pool)
	c.invoke(t, parent, time.Hour)
	timers := c.meteredTimers(t, `{"default":{"runs_per_day":1}}`, usage.ModeEnforce)

	c.fireOnce(t, timers)
	assert.Equal(t, store.StepStateWaiting, c.decisionOf(t, parent, "mail").State)
	assert.Zero(t, c.children(t, parent))
	assert.Zero(t, c.counted(t))

	require.NoError(t, c.q.UpdateRunStatus(t.Context(), filler, domain.RunStateQueued, domain.RunStateCanceled,
		map[string]any{"finished_at": time.Now(), "error": "canceled by a person"}))
	c.dueInvoke(t, parent)
	c.fireOnce(t, timers)
	assert.Equal(t, 1, c.children(t, parent))
	assert.EqualValues(t, 1, c.counted(t))
}

// A child workflow counts as a child job does.
func TestIntegration_WFL303_AChildWorkflowCountsOnTheRunsMeter(t *testing.T) {
	t.Parallel()
	c := newChildQuota(t, "child-workflow-meter")
	slug, workflow, version := "child-"+uuid.NewString(), uuid.NewString(), uuid.NewString()
	_, err := c.pool.Exec(t.Context(), `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`, workflow, c.project, slug)
	require.NoError(t, err)
	_, err = c.pool.Exec(t.Context(), `
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), $4, 3, 'worker', 'default', '1.0')`,
		version, c.project, workflow, slug)
	require.NoError(t, err)
	_, err = c.pool.Exec(t.Context(), `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflow, version)
	require.NoError(t, err)
	parents := []string{c.parent(t), c.parent(t)}
	for _, parent := range parents {
		c.open(t, parent, 0, store.WorkflowWaitStep{
			Key: domain.StepKey("", "mail", 0), Name: "mail", Type: string(domain.StepTypeInvoke),
			Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
				Kind: store.InvokeWorkflow, Slug: slug, Input: json.RawMessage(`{}`),
			}}},
		})
	}
	c.fireOnce(t, c.meteredTimers(t, `{"default":{"runs_per_day":1}}`, usage.ModeEnforce))
	assert.Equal(t, 1, c.children(t, parents[0])+c.children(t, parents[1]))
	assert.EqualValues(t, 1, c.counted(t))
}
