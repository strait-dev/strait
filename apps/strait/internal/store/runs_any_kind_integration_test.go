//go:build integration

package store_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// anyRuns is a project with runs of every kind, inserted as rows.
type anyRuns struct {
	t       *testing.T
	ctx     context.Context
	q       *store.Queries
	project string
	scope   store.ProjectScope
	targets map[domain.RunKind]string
	// base is the creation time of the first run; each next one is a second newer.
	base time.Time
	n    int
}

func newAnyRuns(t *testing.T) *anyRuns {
	t.Helper()
	ctx := context.Background()
	mustClean(t, ctx)
	a := &anyRuns{t: t, ctx: ctx, q: mustStore(t), base: time.Now().Add(-time.Hour).Truncate(time.Second)}
	w := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
	a.project, a.scope = w.project, w.scope
	job := mustCreateJob(t, ctx, a.q, a.project)
	pipeline := testutil.MustCreatePipeline(t, ctx, a.q, &testutil.PipelineOpts{ProjectID: &a.project})
	a.targets = map[domain.RunKind]string{
		domain.RunKindJob: job.ID, domain.RunKindPipeline: pipeline.ID, domain.RunKindWorkflow: w.workflow,
	}
	return a
}

// add inserts a run of kind in state, with more columns from set, and returns its id.
func (a *anyRuns) add(kind domain.RunKind, state domain.RunStateName, set map[string]any) string {
	a.t.Helper()
	id := newID()
	columns := map[string]any{
		"id": id, "project_id": a.project, "kind": string(kind), "definition_id": a.targets[kind], "state": string(state),
		"created_at": a.base.Add(time.Duration(a.n) * time.Second), "triggered_by": "manual",
	}
	a.n++
	if kind == domain.RunKindWorkflow {
		var version string
		require.NoError(a.t, testDB.Pool.QueryRow(a.ctx, `SELECT current_version_id::text FROM workflows WHERE id = $1`,
			a.targets[kind]).Scan(&version))
		columns["version_id"], columns["dispatch_mode"] = version, "worker"
	}
	if state == domain.RunStateFailed || state == domain.RunStateDeadLetter {
		columns["failure_reason"] = "job_error"
	}
	if state.IsFinal() {
		columns["finished_at"] = time.Now()
	}
	for k, v := range set {
		columns[k] = v
	}
	names, values := lo.Keys(columns), make([]any, 0, len(columns))
	placeholders := ""
	for i, name := range names {
		values = append(values, columns[name])
		placeholders += lo.Ternary(i == 0, "$", ", $") + strconv.Itoa(i+1)
	}
	_, err := testDB.Pool.Exec(a.ctx, `INSERT INTO runs (`+strings.Join(names, ", ")+`) VALUES (`+placeholders+`)`, values...)
	require.NoError(a.t, err)
	if state == domain.RunStateRunning && kind != domain.RunKindPipeline {
		_, err = testDB.Pool.Exec(a.ctx, `INSERT INTO run_slots (run_id, project_id, definition_id, queue_name) VALUES ($1, $2, $3, 'default')`,
			id, a.project, a.targets[kind])
		require.NoError(a.t, err)
	}
	return id
}

func (a *anyRuns) list(scope store.TenantScope, filter store.RunFilter) []string {
	a.t.Helper()
	if filter.Limit == 0 {
		filter.Limit = 100
	}
	list, err := a.q.ListRunsOfAnyKind(a.ctx, scope, filter)
	require.NoError(a.t, err)
	return lo.Map(list, func(r domain.Run, _ int) string { return r.ID })
}

func newestFirst(ids ...string) []string {
	out := slices.Clone(ids)
	slices.Reverse(out)
	return out
}

func TestREST562_OneListHoldsTheRunsOfEveryKind(t *testing.T) {
	a := newAnyRuns(t)
	_, pipelineRun, step := mustCreatePipelineStepFixture(t, a.ctx, a.q, a.project, domain.StepRunning)
	_, err := testDB.Pool.Exec(a.ctx, `UPDATE runs SET created_at = $2 WHERE id = $1`, pipelineRun.ID, a.base.Add(-time.Minute))
	require.NoError(t, err)

	// Two attempts of one step: the step names only the second.
	first := a.add(domain.RunKindJob, domain.RunStateFailed, map[string]any{"pipeline_step_run_id": step.ID})
	second := a.add(domain.RunKindJob, domain.RunStateRunning, map[string]any{"pipeline_step_run_id": step.ID})
	nested := a.add(domain.RunKindPipeline, domain.RunStateFailed, map[string]any{"parent_run_id": pipelineRun.ID, "pipeline_step_run_id": step.ID})
	workflow := a.add(domain.RunKindWorkflow, domain.RunStateRunning, map[string]any{"tags": `{"team": "a"}`})
	child := a.add(domain.RunKindJob, domain.RunStateQueued, map[string]any{"parent_run_id": workflow, "priority": 4})
	letter := a.add(domain.RunKindWorkflow, domain.RunStateDeadLetter, map[string]any{"metadata": `{"order": "7"}`})
	batch := newID()
	job := a.add(domain.RunKindJob, domain.RunStateCompleted, map[string]any{"batch_id": batch, "payload": `{"a": {"b": 1}}`, "dispatch_mode": "worker"})
	// A hidden dead letter and a run of another project are in no list.
	a.add(domain.RunKindJob, domain.RunStateDeadLetter, map[string]any{"visible_until": time.Now().Add(-time.Minute)})
	otherProject := newID()
	otherJob := mustCreateJob(t, a.ctx, a.q, otherProject)
	_, err = testDB.Pool.Exec(a.ctx, `INSERT INTO runs (id, project_id, kind, definition_id, state) VALUES ($1, $2, 'job', $3, 'queued')`,
		newID(), otherProject, otherJob.ID)
	require.NoError(t, err)

	every := newestFirst(pipelineRun.ID, first, second, nested, workflow, child, letter, job)
	value := "a"
	for name, tc := range map[string]struct {
		filter store.RunFilter
		want   []string
	}{
		"no filter":              {store.RunFilter{}, every},
		"top level":              {store.RunFilter{TopLevel: true}, newestFirst(pipelineRun.ID, workflow, letter, job)},
		"kind job":               {store.RunFilter{Kinds: []domain.RunKind{domain.RunKindJob}}, newestFirst(first, second, child, job)},
		"kind pipeline":          {store.RunFilter{Kinds: []domain.RunKind{domain.RunKindPipeline}}, newestFirst(pipelineRun.ID, nested)},
		"kind workflow":          {store.RunFilter{Kinds: []domain.RunKind{domain.RunKindWorkflow}}, newestFirst(workflow, letter)},
		"two kinds":              {store.RunFilter{Kinds: []domain.RunKind{domain.RunKindWorkflow, domain.RunKindPipeline}}, newestFirst(pipelineRun.ID, nested, workflow, letter)},
		"status running":         {store.RunFilter{Statuses: []domain.RunStateName{domain.RunStateRunning}}, newestFirst(pipelineRun.ID, second, workflow)},
		"status failed or dead":  {store.RunFilter{Statuses: []domain.RunStateName{domain.RunStateFailed, domain.RunStateDeadLetter}}, newestFirst(first, nested, letter)},
		"every status":           {store.RunFilter{Statuses: domain.RunStates()}, every},
		"kind and status":        {store.RunFilter{Kinds: []domain.RunKind{domain.RunKindWorkflow}, Statuses: []domain.RunStateName{domain.RunStateRunning}}, []string{workflow}},
		"a status no kind has":   {store.RunFilter{Kinds: []domain.RunKind{domain.RunKindPipeline}, Statuses: []domain.RunStateName{domain.RunStateDeadLetter}}, nil},
		"target":                 {store.RunFilter{TargetID: a.targets[domain.RunKindWorkflow]}, newestFirst(workflow, letter)},
		"target and status":      {store.RunFilter{TargetID: a.targets[domain.RunKindJob], Statuses: []domain.RunStateName{domain.RunStateRunning}}, []string{second}},
		"target of another kind": {store.RunFilter{TargetID: a.targets[domain.RunKindWorkflow], Kinds: []domain.RunKind{domain.RunKindJob}}, nil},
		"target that is no id":   {store.RunFilter{TargetID: "x"}, nil},
		"target of others":       {store.RunFilter{TargetID: otherJob.ID}, nil},
		"parent pipeline run":    {store.RunFilter{ParentRunID: pipelineRun.ID}, newestFirst(first, second, nested)},
		"parent workflow run":    {store.RunFilter{ParentRunID: workflow}, []string{child}},
		"tag":                    {store.RunFilter{TagKey: "team", TagValue: &value}, []string{workflow}},
		"metadata":               {store.RunFilter{MetadataKey: "order"}, []string{letter}},
		"batch":                  {store.RunFilter{BatchID: batch}, []string{job}},
		"payload":                {store.RunFilter{PayloadContains: []byte(`{"a": {"b": 1}}`)}, []string{job}},
		"dispatch mode":          {store.RunFilter{DispatchMode: domain.ExecutionModeWorker}, newestFirst(workflow, letter, job)},
		"failure reason":         {store.RunFilter{FailureReason: domain.FailureReasonJobError}, newestFirst(first, nested, letter)},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.want, a.list(a.scope, tc.filter))
			assert.Empty(t, cmpOrder(tc.want, a.list(a.scope, tc.filter)))
			// The same list in pages of two.
			var walked []string
			tc.filter.Limit = 2
			for {
				page, err := a.q.ListRunsOfAnyKind(a.ctx, a.scope, tc.filter)
				require.NoError(t, err)
				walked = append(walked, lo.Map(page, func(r domain.Run, _ int) string { return r.ID })...)
				if len(page) < 2 {
					break
				}
				last := page[len(page)-1]
				tc.filter.Cursor = &domain.PageCursor{CreatedAt: last.CreatedAt, ID: last.ID}
			}
			assert.Empty(t, cmpOrder(tc.want, walked))
		})
	}

	list, err := a.q.ListRunsOfAnyKind(a.ctx, a.scope, store.RunFilter{Limit: 100})
	require.NoError(t, err)
	byID := make(map[string]*domain.Run, len(list))
	for i := range list {
		byID[list[i].ID] = &list[i]
	}
	assert.Equal(t, pipelineRun.ID, byID[first].ParentRunID, "the run of a step names the pipeline run")
	assert.Equal(t, pipelineRun.ID, byID[nested].ParentRunID)
	assert.Equal(t, workflow, byID[child].ParentRunID)
	assert.False(t, byID[second].TopLevel() || byID[nested].TopLevel())
	assert.True(t, byID[workflow].TopLevel())
	assert.Nil(t, byID[job].Payload, "a list leaves the values out")
}

func cmpOrder(want, got []string) string {
	if slices.Equal(want, got) || len(want)+len(got) == 0 {
		return ""
	}
	return "want " + strings.Join(want, ",") + " got " + strings.Join(got, ",")
}

func TestREST125_AWalkOverTheRunsWhileRunsAreAdded(t *testing.T) {
	a := newAnyRuns(t)
	kinds := []domain.RunKind{domain.RunKindJob, domain.RunKindPipeline, domain.RunKindWorkflow}
	var before []string
	same := a.base
	for i := range 12 {
		// Runs that share one creation time are told apart by id.
		before = append(before, a.add(kinds[i%3], domain.RunStateRunning, map[string]any{"created_at": same.Add(time.Duration(i/4) * time.Second)}))
	}
	var walked []string
	filter := store.RunFilter{Limit: 5}
	for {
		page, err := a.q.ListRunsOfAnyKind(a.ctx, a.scope, filter)
		require.NoError(t, err)
		walked = append(walked, lo.Map(page, func(r domain.Run, _ int) string { return r.ID })...)
		if len(page) < filter.Limit {
			break
		}
		last := page[len(page)-1]
		filter.Cursor = &domain.PageCursor{CreatedAt: last.CreatedAt, ID: last.ID}
		a.add(domain.RunKindJob, domain.RunStateQueued, map[string]any{"created_at": time.Now()})
		a.add(domain.RunKindWorkflow, domain.RunStateQueued, map[string]any{"created_at": time.Now()})
	}
	assert.Len(t, walked, len(before), "no run twice and no new one")
	assert.ElementsMatch(t, before, walked, "no run left out")
}

func TestREST563_OneReadOfARunOfAnyKind(t *testing.T) {
	a := newAnyRuns(t)
	job := a.add(domain.RunKindJob, domain.RunStateFailed, map[string]any{
		"job_version": 3, "payload": `{"a": 1}`, "attempt": 2, "max_attempts": 5, "created_by": "user:1", "schedule_name": "nightly",
		"schedule_id": newID(), "priority": 7, "error": "boom",
	})
	trace := `{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}`
	pipeline := a.add(domain.RunKindPipeline, domain.RunStateFailed, map[string]any{
		"job_version": 2, "pipeline_version_id": "ver_abc", "max_parallel_steps": 4, "undo_state": "done", "trace_context": trace,
		"step_overrides": `[{"step_ref": "a", "enabled": false}]`,
	})
	workflow := a.add(domain.RunKindWorkflow, domain.RunStateRunning, nil)

	get := func(id string) *domain.Run {
		t.Helper()
		run, err := a.q.GetRunOfAnyKind(a.ctx, a.scope, id, nil)
		require.NoError(t, err)
		return run
	}
	run := get(job)
	assert.Equal(t, domain.RunTarget{Kind: domain.RunKindJob, ID: a.targets[domain.RunKindJob], Version: 3}, run.Target)
	assert.Equal(t, domain.RunStateFailed, run.Status)
	assert.JSONEq(t, `{"a": 1}`, string(run.Payload))
	assert.Equal(t, []string{"user:1", "nightly", "boom"}, []string{run.CreatedBy, run.ScheduleName, run.Error})
	require.NotNil(t, run.Call)
	assert.Nil(t, run.Pipeline)
	assert.Equal(t, []int{2, 5, 7}, []int{run.Call.Attempt, run.Call.MaxAttempts, run.Call.Priority})

	run = get(pipeline)
	assert.Equal(t, domain.RunTarget{Kind: domain.RunKindPipeline, ID: a.targets[domain.RunKindPipeline], Version: 2, VersionID: "ver_abc"}, run.Target)
	assert.Nil(t, run.Call)
	require.NotNil(t, run.Pipeline)
	assert.Equal(t, domain.UndoDone, run.Pipeline.UndoStatus)
	assert.Equal(t, 4, run.Pipeline.MaxParallelSteps)
	assert.Len(t, run.Pipeline.StepOverrides, 1)
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", run.TraceID)

	run = get(workflow)
	assert.Equal(t, domain.RunKindWorkflow, run.Kind)
	assert.Equal(t, "v1", run.Target.CodeVersion)
	assert.NotEmpty(t, run.Target.VersionID)
	assert.Zero(t, run.Target.Version)

	kinds, err := a.q.GetRunKinds(a.ctx, a.scope, []string{job, pipeline, workflow, newID(), "x"})
	require.NoError(t, err)
	assert.Equal(t, map[string]domain.RunKind{
		job: domain.RunKindJob, pipeline: domain.RunKindPipeline, workflow: domain.RunKindWorkflow,
	}, kinds)

	other := scopedProject(newID())
	for _, id := range []string{job, pipeline, workflow} {
		_, err := a.q.GetRunOfAnyKind(a.ctx, other, id, nil)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	}
	kinds, err = a.q.GetRunKinds(a.ctx, other, []string{job, pipeline, workflow})
	require.NoError(t, err)
	assert.Empty(t, kinds)
	_, err = a.q.GetRunOfAnyKind(a.ctx, a.scope, "x", nil)
	require.ErrorIs(t, err, store.ErrRunNotFound)
}

func TestREST567_HiddenRunsAndTheReachOfAnEnvironmentKey(t *testing.T) {
	a := newAnyRuns(t)
	environment := func(name string) string {
		env := &domain.Environment{ProjectID: a.project, Name: name, Slug: name}
		require.NoError(t, a.q.CreateEnvironment(a.ctx, a.scope, env))
		return env.ID
	}
	mine, theirs := environment("mine"), environment("theirs")
	hidden := a.add(domain.RunKindWorkflow, domain.RunStateDeadLetter, map[string]any{"visible_until": time.Now().Add(-time.Minute)})
	_, err := a.q.GetRunOfAnyKind(a.ctx, a.scope, hidden, nil)
	require.ErrorIs(t, err, store.ErrRunNotFound)
	kinds, err := a.q.GetRunKinds(a.ctx, a.scope, []string{hidden})
	require.NoError(t, err)
	assert.Empty(t, kinds)

	key := scopedProjectEnvironment(t, a.project, mine)
	var reached []string
	var unpinned string
	for _, kind := range []domain.RunKind{domain.RunKindJob, domain.RunKindPipeline, domain.RunKindWorkflow} {
		in := a.add(kind, domain.RunStateRunning, map[string]any{"environment_id": mine})
		out := a.add(kind, domain.RunStateRunning, map[string]any{"environment_id": theirs})
		none := a.add(kind, domain.RunStateRunning, nil)
		reached = append(reached, in)
		// The check is only asked for a pipeline run that is pinned to nothing.
		allowed := func(_ context.Context, run *domain.Run) (bool, error) { return run.ID != out, nil }
		run, err := a.q.GetRunOfAnyKind(a.ctx, key, in, nil)
		require.NoError(t, err)
		assert.Equal(t, mine, run.EnvironmentID)
		_, err = a.q.GetRunOfAnyKind(a.ctx, key, out, func(context.Context, *domain.Run) (bool, error) { return true, nil })
		require.ErrorIs(t, err, store.ErrRunNotFound)
		_, err = a.q.GetRunOfAnyKind(a.ctx, key, none, allowed)
		if kind == domain.RunKindPipeline {
			require.NoError(t, err)
			unpinned = none
		} else {
			require.ErrorIs(t, err, store.ErrRunNotFound)
		}
	}
	_, err = a.q.GetRunOfAnyKind(a.ctx, key, unpinned, nil)
	require.ErrorIs(t, err, store.ErrRunNotFound, "with no check the answer is no")
	_, err = a.q.GetRunOfAnyKind(a.ctx, key, unpinned, func(context.Context, *domain.Run) (bool, error) { return false, nil })
	require.ErrorIs(t, err, store.ErrRunNotFound)
	failed := errors.New("no answer")
	_, err = a.q.GetRunOfAnyKind(a.ctx, key, unpinned, func(context.Context, *domain.Run) (bool, error) { return false, failed })
	require.ErrorIs(t, err, failed)

	assert.ElementsMatch(t, reached, a.list(key, store.RunFilter{}))
	assert.ElementsMatch(t, reached, a.list(key, store.RunFilter{Statuses: []domain.RunStateName{domain.RunStateRunning}}))
}

func TestREST580_AReplayOfAWorkflowRunKeepsWhoAskedForIt(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
	m := f.deadLetter()
	replay, err := q.ReplayWorkflowDeadLetterFor(ctx, f.scope, m.id,
		store.WorkflowReplayRequest{CreatedBy: "user:ana", Metadata: map[string]string{"ticket": "42"}}, nil, store.WorkflowReplayRunCreator(nil))
	require.NoError(t, err)
	require.True(t, replay.Created)

	again, err := q.ReplayWorkflowDeadLetterFor(ctx, f.scope, m.id, store.WorkflowReplayRequest{CreatedBy: "user:bob"}, nil, store.WorkflowReplayRunCreator(nil))
	require.NoError(t, err)
	assert.False(t, again.Created)
	assert.Equal(t, replay.RunID, again.RunID, "a second request learns the id of the first replay")

	run, err := q.GetRunOfAnyKind(ctx, f.scope, replay.RunID, nil)
	require.NoError(t, err)
	assert.Equal(t, "user:ana", run.CreatedBy)
	assert.Equal(t, "42", run.Metadata["ticket"])
	assert.Equal(t, m.id, run.ReplayOfRunID)
}
