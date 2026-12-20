package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// The reads that show a caller runs of every kind as one thing. A hidden dead letter is in none of them, and a key of
// one environment finds only the runs that are pinned to it.

// RunReachCheck reports whether the caller may read a pipeline run that is pinned to no environment. The steps of its
// version decide that, which a statement on runs cannot tell (access.StartTargets.CheckRunRead).
type RunReachCheck func(ctx context.Context, run *domain.Run) (bool, error)

// RunFilter narrows ListRunsOfAnyKind. The zero value of a field filters nothing.
type RunFilter struct {
	Kinds    []domain.RunKind
	Statuses []domain.RunStateName
	// TargetID is a job, a pipeline or a workflow.
	TargetID string
	// ParentRunID lists the runs another run started, also the runs of the steps of a pipeline run.
	ParentRunID string
	// TopLevel lists only the runs that no other run started.
	TopLevel bool

	// TagValue and MetadataValue narrow a key to one value.
	TagKey, MetadataKey     string
	TagValue, MetadataValue *string

	TriggeredBy     string
	BatchID         string
	ScheduleID      string
	PayloadContains json.RawMessage
	DispatchMode    domain.ExecutionMode
	FailureReason   domain.FailureReason

	Limit  int
	Cursor *domain.PageCursor
}

// runParentColumn is the run that started r: the one it names, or the pipeline run whose step it is. A job run of a
// step has no parent of its own, because a parent waits for its children and ends them.
const runParentColumn = `COALESCE(r.parent_run_id::text, (
		SELECT s.pipeline_run_id::text FROM pipeline_step_runs s WHERE s.id = r.pipeline_step_run_id), '')`

// anyRunColumns is what scanAnyRun reads of runs r. The versions of a pipeline have ids of their own form, in a column
// of their own.
func anyRunColumns(summary bool) string {
	return runColumns("r", RunHeartbeatColumn("r"), summary) + `,
		r.kind, COALESCE(r.environment_id::text, ''), ` + runParentColumn + `, COALESCE(r.queue_name, ''), r.trace_context,
		COALESCE(r.pipeline_version_id, ''),
		COALESCE((SELECT v.code_version FROM workflow_versions v WHERE r.kind = 'workflow' AND v.id = r.version_id), ''),
		r.undo_state, COALESCE(r.max_parallel_steps, 0), r.step_overrides, r.expected_completion_at,
		COALESCE((SELECT u.waits_for_undo_of::text FROM pipeline_undo_waits u
			WHERE r.kind = 'pipeline' AND r.replay_of_run_id IS NOT NULL AND u.run_id = r.id), '')`
}

func scanAnyRun(row scanTarget) (*domain.Run, error) {
	var (
		kind                           domain.RunKind
		environmentID, parent, queue   string
		pipelineVersionID, codeVersion string
		traceContext, overrides        []byte
		undo                           *domain.UndoState
		block                          domain.RunPipeline
	)
	base, err := dbscan.ScanRunWith(row, &kind, &environmentID, &parent, &queue, &traceContext, &pipelineVersionID, &codeVersion,
		&undo, &block.MaxParallelSteps, &overrides, &block.ExpectedCompletionAt, &block.WaitsForUndoOf)
	if err != nil {
		return nil, err
	}
	run := newAnyRun(base)
	run.Kind, run.EnvironmentID, run.ParentRunID = kind, environmentID, parent
	run.Target.Kind, run.Target.CodeVersion = kind, codeVersion
	if kind != domain.RunKindPipeline {
		run.Call = newRunCall(base)
		run.Call.QueueName = queue
		if kind != domain.RunKindJob {
			// The number is that of a job version, and other kinds have only the default of the column.
			run.Target.Version = 0
		}
		return run, nil
	}
	run.Target.VersionID = pipelineVersionID
	block.UndoStatus = lo.FromPtr(undo)
	block.ParentStepRunID = base.PipelineStepRunID
	if len(overrides) > 0 {
		if err := json.Unmarshal(overrides, &block.StepOverrides); err != nil {
			return nil, fmt.Errorf("unmarshal step overrides: %w", err)
		}
	}
	if len(traceContext) > 0 {
		var trace map[string]string
		if err := json.Unmarshal(traceContext, &trace); err != nil {
			return nil, fmt.Errorf("unmarshal trace context: %w", err)
		}
		run.TraceID = domain.TraceID(trace[traceparentKey])
	}
	run.Pipeline = &block
	return run, nil
}

func newAnyRun(r *domain.JobRun) *domain.Run {
	return &domain.Run{
		ID: r.ID, ProjectID: r.ProjectID, Target: domain.RunTarget{ID: r.JobID, Version: r.JobVersion, VersionID: r.JobVersionID},
		Status: r.Status, FailureReason: r.FailureReason, Error: r.Error,
		TriggeredBy: r.TriggeredBy, CreatedBy: r.CreatedBy, ReplayOfRunID: r.ReplayOfRunID,
		ScheduleID: r.ScheduleID, ScheduleName: r.ScheduleName,
		Tags: r.Tags, Metadata: r.Metadata, TraceID: r.TraceID, Payload: r.Payload, PayloadRef: r.PayloadRef,
		CreatedAt: r.CreatedAt, ScheduledAt: r.ScheduledAt, StartedAt: r.StartedAt, FinishedAt: r.FinishedAt, DeadlineAt: r.DeadlineAt,
	}
}

func newRunCall(r *domain.JobRun) *domain.RunCall {
	return &domain.RunCall{
		Attempt: r.Attempt, MaxAttempts: r.MaxAttempts, DispatchMode: r.ExecutionMode, Priority: r.Priority,
		ConcurrencyKey: r.ConcurrencyKey, IdempotencyKey: r.IdempotencyKey, BatchID: r.BatchID,
		ExpiresAt: r.ExpiresAt, NextRetryAt: r.NextRetryAt, RetryingSince: r.RetryingSince, HeartbeatAt: r.HeartbeatAt,
		Result: r.Result, ResultRef: r.ResultRef, DeclaredError: r.DeclaredError,
		PipelineStepRunID: r.PipelineStepRunID, ContinuedFromRunID: r.ContinuationOf, LineageDepth: r.LineageDepth,
		DebugMode: r.DebugMode, TimeoutSecsOverride: r.TimeoutSecsOverride, ExecutionTrace: r.ExecutionTrace,
	}
}

// GetRunOfAnyKind returns one run of the scope with its values. A run of another project or environment, a hidden one
// and a missing one are all ErrRunNotFound. A scope of one environment also finds a pipeline run that is pinned to
// none when reaches allows it; with a nil reaches it does not.
func (q *Queries) GetRunOfAnyKind(ctx context.Context, scope TenantScope, id string, reaches RunReachCheck) (*domain.Run, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunOfAnyKind")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get run of any kind: %w", err)
	}
	if uuid.Validate(id) != nil {
		return nil, ErrRunNotFound
	}
	run, err := scanAnyRun(q.db.QueryRow(ctx, `
		SELECT `+anyRunColumns(false)+` FROM runs r
		WHERE r.id = $1 AND r.project_id = $2 AND `+visibleRun+` AND `+liveProject("$2")+`
		  AND ($3::text = '' OR r.environment_id = NULLIF($3::text, '')::uuid OR (r.environment_id IS NULL AND r.kind = 'pipeline'))`,
		id, projectID, environmentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get run of any kind: %w", err)
	}
	if environmentID == "" || run.EnvironmentID == environmentID {
		return run, nil
	}
	if reaches == nil {
		return nil, ErrRunNotFound
	}
	reached, err := reaches(ctx, run)
	if err != nil {
		return nil, fmt.Errorf("get run of any kind: check the environment: %w", err)
	}
	if !reached {
		return nil, ErrRunNotFound
	}
	return run, nil
}

// GetRunKinds returns the kind of each run of the scope among ids. An id that is missing, hidden or outside the scope
// is absent, and so is, for a scope of one environment, a pipeline run that is pinned to none.
func (q *Queries) GetRunKinds(ctx context.Context, scope TenantScope, ids []string) (map[string]domain.RunKind, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunKinds")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get run kinds: %w", err)
	}
	ids = lo.Filter(ids, func(id string, _ int) bool { return uuid.Validate(id) == nil })
	kinds := make(map[string]domain.RunKind, len(ids))
	if len(ids) == 0 {
		return kinds, nil
	}
	args := sqlArgs{ids, projectID}
	// run-kinds: all. It is the statement that tells the kinds apart.
	rows, err := q.db.Query(ctx, `
		SELECT r.id::text, r.kind FROM runs r
		WHERE r.id = ANY($1::uuid[]) AND r.project_id = $2 AND `+visibleRun+` AND `+liveProject("$2")+
		inEnvironment(&args, "r.environment_id", environmentID), args...)
	if err != nil {
		return nil, fmt.Errorf("get run kinds: %w", err)
	}
	var id string
	var kind domain.RunKind
	_, err = pgx.ForEachRow(rows, []any{&id, &kind}, func() error {
		kinds[id] = kind
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("get run kinds: %w", err)
	}
	return kinds, nil
}

// ListRunsOfAnyKind lists the runs of the scope as summaries, newest first, with the runs that other runs started.
// A walk over its pages stays right while runs are added: they come before its first row.
func (q *Queries) ListRunsOfAnyKind(ctx context.Context, scope TenantScope, filter RunFilter) ([]domain.Run, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsOfAnyKind")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list runs of any kind: %w", err)
	}
	for _, id := range []string{filter.TargetID, filter.ParentRunID, filter.BatchID, filter.ScheduleID} {
		if id != "" && uuid.Validate(id) != nil {
			return []domain.Run{}, nil
		}
	}
	args := sqlArgs{projectID}
	pages := filter.pages(&args)
	if len(pages) == 0 {
		return []domain.Run{}, nil
	}
	order := keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(filter.Limit)
	where := filter.conditions(&args, environmentID) + keysetAfter(&args, filter.Cursor, "r.created_at", "r.id", newestFirst)
	// Each page is read from the index that fits it, and only the rows of the answer are read whole.
	// run-kinds: all. The pages name the kinds of the filter.
	found := strings.Join(lo.Map(pages, func(page string, _ int) string {
		return `(SELECT r.id, r.created_at FROM runs r WHERE r.project_id = $1` + page + where + order + `)`
	}), " UNION ALL ")
	// run-kinds: all. The filter names the kinds, and the caller reads which one a run is.
	rows, err := q.db.Query(ctx, `
		SELECT `+anyRunColumns(true)+` FROM runs r
		WHERE `+liveProject("$1")+` AND r.id = ANY(ARRAY(SELECT id FROM (`+found+`) f`+order+`))`+
		keysetOrder("r.created_at", "r.id", newestFirst), args...)
	if err != nil {
		return nil, fmt.Errorf("list runs of any kind: %w", err)
	}
	return collectList(rows, "list runs of any kind", filter.Limit, scanAnyRun)
}

// pages returns the conditions on kind and state whose lists together make the list, each run in one of them. The
// index of the runs of a project by state names the states of a pipeline run apart from those of the others, and finds
// running runs only among the queued ones, so a list of states is one page for each, and the running runs come from the
// slots. A list that names a target, a parent, a batch or a schedule is read from the index of that.
func (f RunFilter) pages(args *sqlArgs) []string {
	kinds, states := lo.Uniq(f.Kinds), lo.Uniq(f.Statuses)
	onlyPipelines := len(kinds) == 1 && kinds[0] == domain.RunKindPipeline
	if f.hasOwnIndex() || (len(states) == 0 && !onlyPipelines) {
		page := runKindTerm(args, kinds)
		if len(states) > 0 {
			// state-ok: the list names a target, a parent, a batch or a schedule, whose index it is read from.
			page += " AND r.state = ANY(" + args.add(states) + ")"
		}
		return []string{page}
	}

	var pages []string
	if len(kinds) == 0 || slices.Contains(kinds, domain.RunKindPipeline) {
		ofPipeline := domain.RunStatesOf(domain.RunKindPipeline)
		if len(states) > 0 {
			ofPipeline = lo.Intersect(ofPipeline, states)
		}
		for _, state := range ofPipeline {
			pages = append(pages, " AND r.kind = 'pipeline' AND r.index_state = "+args.add("pipeline_"+string(state)))
		}
	}
	if onlyPipelines {
		return pages
	}
	return append(pages, calledRunPages(args, lo.Without(kinds, domain.RunKindPipeline), states)...)
}

// hasOwnIndex reports whether the filter names something whose runs an index holds.
func (f RunFilter) hasOwnIndex() bool {
	return f.TargetID != "" || f.ParentRunID != "" || f.BatchID != "" || f.ScheduleID != ""
}

// calledRunPages is pages for the runs that are no pipeline runs, of kinds or of all of them.
func calledRunPages(args *sqlArgs, kinds []domain.RunKind, states []domain.RunStateName) []string {
	called := " AND r.kind <> 'pipeline'" + runKindTerm(args, kinds)
	return lo.Map(states, func(state domain.RunStateName, _ int) string {
		if state == domain.RunStateRunning {
			return called + " AND r.state = 'running' AND r.id IN (SELECT s.run_id FROM " + projectSlots("= $1") + ")"
		}
		return called + " AND r.state = " + args.add(state) + " AND r.index_state = " + args.add(runIndexState(state))
	})
}

// runKindTerm keeps the runs r of kinds, all of them for none. One kind is a literal, not a parameter, so that the
// index of the workflow runs fits it in a plan that is kept.
func runKindTerm(args *sqlArgs, kinds []domain.RunKind) string {
	switch {
	case len(kinds) == 0:
		return ""
	case len(kinds) == 1 && kinds[0] == domain.RunKindWorkflow:
		return " AND r.kind = 'workflow'"
	default:
		return " AND r.kind = ANY(" + args.add(kinds) + ")"
	}
}

// conditions are the terms over runs r that every page of the list has.
func (f RunFilter) conditions(args *sqlArgs, environmentID string) string {
	var equal strings.Builder
	for _, term := range []struct{ is, value string }{
		{"r.definition_id = ", f.TargetID},
		{"r.batch_id = ", f.BatchID},
		{"r.schedule_id = ", f.ScheduleID},
		{"r.triggered_by = ", f.TriggeredBy},
		{"r.dispatch_mode = ", string(f.DispatchMode)},
		{"r.failure_reason = ", string(f.FailureReason)},
	} {
		if term.value != "" {
			equal.WriteString(" AND " + term.is + args.add(term.value))
		}
	}
	where := " AND " + visibleRun + inEnvironment(args, "r.environment_id", environmentID) + equal.String()
	if f.ParentRunID != "" {
		parent := args.add(f.ParentRunID)
		// run-kinds: all. A run of any kind starts others, and the page of the list names the kinds it takes.
		where += ` AND r.id = ANY(ARRAY(
				SELECT c.id FROM runs c WHERE c.parent_run_id = ` + parent + `
				UNION
				SELECT c.id FROM pipeline_step_runs s JOIN runs c ON c.pipeline_step_run_id = s.id WHERE s.pipeline_run_id = ` + parent + `))`
	}
	if f.TopLevel {
		where += " AND r.parent_run_id IS NULL AND r.pipeline_step_run_id IS NULL"
	}
	if f.TagKey != "" {
		where += " AND " + jsonKeyTerm(args, "r.tags", f.TagKey, f.TagValue)
	}
	if f.MetadataKey != "" {
		where += " AND " + jsonKeyTerm(args, "r.metadata", f.MetadataKey, f.MetadataValue)
	}
	if len(f.PayloadContains) > 0 {
		where += " AND r.payload @> " + args.add(f.PayloadContains) + "::jsonb"
	}
	return where
}
