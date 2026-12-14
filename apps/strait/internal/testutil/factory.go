//go:build integration

//nolint:revive // test factory helpers intentionally keep testing.TB first for assertion ergonomics.
package testutil

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

var seq atomic.Int64

func nextSeq() int64 { return seq.Add(1) }

type JobOpts struct {
	ID            *string
	ProjectID     *string
	Name          *string
	Slug          *string
	Description   *string
	Cron          *string
	PayloadSchema []byte
	EndpointURL   *string
	MaxAttempts   *int
	TimeoutSecs   *int
	Enabled       *bool
	WebhookURL    *string
	WebhookSecret *string
}

func BuildJob(opts *JobOpts) *domain.Job {
	n := nextSeq()
	job := &domain.Job{
		ID:            uuid.Must(uuid.NewV7()).String(),
		ProjectID:     ID(fmt.Sprintf("project-%d", n)),
		Name:          fmt.Sprintf("job-%d", n),
		Slug:          fmt.Sprintf("slug-%d", n),
		PayloadSchema: json.RawMessage(`{"type":"object"}`),
		EndpointURL:   "https://example.com/webhook",
		MaxAttempts:   3,
		TimeoutSecs:   300,
		Enabled:       true,
	}

	if opts == nil {
		return job
	}

	if opts.ID != nil {
		job.ID = *opts.ID
	}
	if opts.ProjectID != nil {
		job.ProjectID = *opts.ProjectID
	}
	if opts.Name != nil {
		job.Name = *opts.Name
	}
	if opts.Slug != nil {
		job.Slug = *opts.Slug
	}
	if opts.Description != nil {
		job.Description = *opts.Description
	}
	if opts.Cron != nil {
		job.Cron = *opts.Cron
	}
	if opts.PayloadSchema != nil {
		job.PayloadSchema = append([]byte(nil), opts.PayloadSchema...)
	}
	if opts.EndpointURL != nil {
		job.EndpointURL = *opts.EndpointURL
	}
	if opts.MaxAttempts != nil {
		job.MaxAttempts = *opts.MaxAttempts
	}
	if opts.TimeoutSecs != nil {
		job.TimeoutSecs = *opts.TimeoutSecs
	}
	if opts.Enabled != nil {
		job.Enabled = *opts.Enabled
	}
	if opts.WebhookURL != nil {
		job.WebhookURL = *opts.WebhookURL
	}
	if opts.WebhookSecret != nil {
		job.WebhookSecret = *opts.WebhookSecret
	}

	return job
}

func MustCreateJob(tb testing.TB, ctx context.Context, s store.Store, opts *JobOpts) *domain.Job {
	tb.Helper()

	job := BuildJob(opts)
	if err := s.CreateJob(ctx, job); err != nil {
		tb.Fatalf("CreateJob() error = %v", err)
	}

	return job
}

type RunOpts struct {
	ID             *string
	Status         *domain.RunStateName
	Attempt        *int
	Payload        []byte
	TriggeredBy    *string
	ScheduledAt    *time.Time
	Priority       *int
	IdempotencyKey *string
	ParentRunID    *string
}

// FailureReasonFor returns the reason a seeded run needs in the given state:
// job_error for failed and dead_letter, none otherwise.
func FailureReasonFor(status domain.RunStateName) domain.FailureReason {
	if status == domain.RunStateFailed || status == domain.RunStateDeadLetter {
		return domain.FailureReasonJobError
	}
	return domain.FailureReasonNone
}

func BuildRun(job *domain.Job, opts *RunOpts) *domain.JobRun {
	run := &domain.JobRun{
		ID:            uuid.Must(uuid.NewV7()).String(),
		JobID:         job.ID,
		ProjectID:     job.ProjectID,
		Status:        "",
		Attempt:       1,
		Payload:       json.RawMessage(`{"test":true}`),
		TriggeredBy:   "manual",
		Priority:      0,
		ExecutionMode: domain.ExecutionModeHTTP,
	}

	if opts == nil {
		return run
	}

	if opts.ID != nil {
		run.ID = *opts.ID
	}
	if opts.Status != nil {
		run.Status = *opts.Status
		run.FailureReason = FailureReasonFor(run.Status)
	}
	if opts.Attempt != nil {
		run.Attempt = *opts.Attempt
	}
	if opts.Payload != nil {
		run.Payload = append([]byte(nil), opts.Payload...)
	}
	if opts.TriggeredBy != nil {
		run.TriggeredBy = *opts.TriggeredBy
	}
	if opts.ScheduledAt != nil {
		t := *opts.ScheduledAt
		run.ScheduledAt = &t
	}
	if opts.Priority != nil {
		run.Priority = *opts.Priority
	}
	if opts.IdempotencyKey != nil {
		run.IdempotencyKey = *opts.IdempotencyKey
	}
	if opts.ParentRunID != nil {
		run.ParentRunID = *opts.ParentRunID
	}

	return run
}

func MustCreateRun(tb testing.TB, ctx context.Context, s store.Store, job *domain.Job, opts *RunOpts) *domain.JobRun {
	tb.Helper()

	run := BuildRun(job, opts)
	if err := s.CreateRun(ctx, run); err != nil {
		tb.Fatalf("CreateRun() error = %v", err)
	}

	return run
}

// MustRecordCall records that the claim of a running run sent its call, as the executor does right
// before it. A run owes its cost only when it has such a record.
func MustRecordCall(tb testing.TB, ctx context.Context, q *store.Queries, run *domain.JobRun) {
	tb.Helper()

	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		tb.Fatalf("NewProjectScope() error = %v", err)
	}
	recorded, err := q.RecordCallSent(ctx, scope, run.ID, run.ClaimGeneration, store.CallPrimary)
	if err != nil || !recorded {
		tb.Fatalf("RecordCallSent() = %t, error = %v", recorded, err)
	}
}

// MustAwaitChild makes the waiting parent wait for the child, as an awaited
// spawn does: an event wait of its own and a place in the count of them.
func MustAwaitChild(tb testing.TB, ctx context.Context, q *store.Queries, parent *domain.JobRun, childID string) {
	tb.Helper()

	err := q.CreateEventTrigger(ctx, &domain.EventTrigger{
		ID:          uuid.Must(uuid.NewV7()).String(),
		EventKey:    domain.SpawnAwaitEventKeyPrefix + childID,
		ProjectID:   parent.ProjectID,
		SourceType:  "job_run",
		JobRunID:    parent.ID,
		Status:      "waiting",
		TimeoutSecs: 3600,
		RequestedAt: time.Now(),
		ExpiresAt:   time.Now().Add(time.Hour),
	})
	if err != nil {
		tb.Fatalf("CreateEventTrigger() error = %v", err)
	}
	if err := q.AwaitRunChild(ctx, parent.ID); err != nil {
		tb.Fatalf("AwaitRunChild() error = %v", err)
	}
}

func MustEnqueueRun(tb testing.TB, ctx context.Context, q queue.Queue, job *domain.Job, opts *RunOpts) *domain.JobRun {
	tb.Helper()

	run := BuildRun(job, opts)
	if err := q.Enqueue(ctx, run); err != nil {
		tb.Fatalf("Enqueue() error = %v", err)
	}

	return run
}

type PipelineOpts struct {
	ID          *string
	ProjectID   *string
	Name        *string
	Slug        *string
	Description *string
	Enabled     *bool
	Version     *int
}

func BuildPipeline(opts *PipelineOpts) *domain.Pipeline {
	n := nextSeq()
	wf := &domain.Pipeline{
		ID:        uuid.Must(uuid.NewV7()).String(),
		ProjectID: ID(fmt.Sprintf("project-%d", n)),
		Name:      fmt.Sprintf("pipeline-%d", n),
		Slug:      fmt.Sprintf("wf-slug-%d", n),
		Enabled:   true,
		Version:   1,
	}

	if opts == nil {
		return wf
	}

	if opts.ID != nil {
		wf.ID = *opts.ID
	}
	if opts.ProjectID != nil {
		wf.ProjectID = *opts.ProjectID
	}
	if opts.Name != nil {
		wf.Name = *opts.Name
	}
	if opts.Slug != nil {
		wf.Slug = *opts.Slug
	}
	if opts.Description != nil {
		wf.Description = *opts.Description
	}
	if opts.Enabled != nil {
		wf.Enabled = *opts.Enabled
	}
	if opts.Version != nil {
		wf.Version = *opts.Version
	}

	return wf
}

func MustCreatePipeline(tb testing.TB, ctx context.Context, s store.Store, opts *PipelineOpts) *domain.Pipeline {
	tb.Helper()

	wf := BuildPipeline(opts)
	if err := s.CreatePipeline(ctx, wf); err != nil {
		tb.Fatalf("CreatePipeline() error = %v", err)
	}

	return wf
}

type PipelineStepOpts struct {
	ID         *string
	PipelineID *string
	JobID      *string
	StepRef    *string
	DependsOn  []string
	Condition  json.RawMessage
	OnFailure  *domain.FailurePolicy
	Payload    json.RawMessage
}

func BuildPipelineStep(pipelineID string, opts *PipelineStepOpts) *domain.PipelineStep {
	n := nextSeq()
	step := &domain.PipelineStep{
		ID:         uuid.Must(uuid.NewV7()).String(),
		PipelineID: pipelineID,
		JobID:      uuid.Must(uuid.NewV7()).String(),
		StepRef:    fmt.Sprintf("step-%d", n),
	}

	if opts == nil {
		return step
	}

	if opts.ID != nil {
		step.ID = *opts.ID
	}
	if opts.PipelineID != nil {
		step.PipelineID = *opts.PipelineID
	}
	if opts.JobID != nil {
		step.JobID = *opts.JobID
	}
	if opts.StepRef != nil {
		step.StepRef = *opts.StepRef
	}
	if opts.DependsOn != nil {
		step.DependsOn = append([]string(nil), opts.DependsOn...)
	}
	if opts.Condition != nil {
		step.Condition = append(json.RawMessage(nil), opts.Condition...)
	}
	if opts.OnFailure != nil {
		step.OnFailure = *opts.OnFailure
	}
	if opts.Payload != nil {
		step.Payload = append(json.RawMessage(nil), opts.Payload...)
	}

	return step
}

// AddPipelineStep adds a step to the current version of its pipeline, which nothing but a test may do: the
// database keeps a version as it is. A product caller gives the steps to CreatePipeline or PublishPipeline.
func AddPipelineStep(ctx context.Context, s store.Store, step *domain.PipelineStep) error {
	db, ok := s.(interface {
		WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
	})
	if !ok {
		return fmt.Errorf("add pipeline step: %T has no transactions", s)
	}
	step.ID = cmp.Or(step.ID, uuid.Must(uuid.NewV7()).String())
	step.OnFailure = cmp.Or(step.OnFailure, domain.FailPipeline)
	step.StepType = step.StepType.OrJob()
	step.RetryBackoff = cmp.Or(step.RetryBackoff, domain.RetryBackoffExponential)
	step.ResourceClass = cmp.Or(step.ResourceClass, "small")
	if step.DependsOn == nil {
		step.DependsOn = []string{}
	}
	if step.CreatedAt.IsZero() {
		step.CreatedAt = time.Now().UTC()
	}
	doc, err := json.Marshal(step)
	if err != nil {
		return fmt.Errorf("add pipeline step: %w", err)
	}
	return db.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		return EditPipelineVersion(ctx, tx, step.PipelineID, 0,
			`jsonb_set(definition, '{steps}', COALESCE(NULLIF(definition -> 'steps', 'null'), '[]') || $3::jsonb)`, string(doc))
	})
}

// EditPipelineVersion sets the document of a version to the SQL of definition, which reads args from $3.
// Version 0 is the current one. tx is a transaction of a test database.
func EditPipelineVersion(ctx context.Context, tx store.DBTX, pipelineID string, version int, definition string, args ...any) error {
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
		return fmt.Errorf("edit pipeline version: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE pipeline_versions v SET definition = `+definition+`
		WHERE pipeline_id = $1
		  AND version = COALESCE(NULLIF($2, 0), (SELECT w.version FROM pipelines w WHERE w.id = $1))`,
		append([]any{pipelineID, version}, args...)...)
	if err != nil {
		return fmt.Errorf("edit pipeline version: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("edit pipeline version: pipeline %s has no version %d", pipelineID, version)
	}
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = origin`)
	return err
}

// MustEditPipelineVersion is EditPipelineVersion in a transaction of its own.
func MustEditPipelineVersion(tb testing.TB, ctx context.Context, db store.TxBeginner, pipelineID string, version int, definition string, args ...any) {
	tb.Helper()

	tx, err := db.Begin(ctx)
	if err != nil {
		tb.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := EditPipelineVersion(ctx, tx, pipelineID, version, definition, args...); err != nil {
		tb.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		tb.Fatalf("commit: %v", err)
	}
}

func MustCreatePipelineStep(tb testing.TB, ctx context.Context, s store.Store, pipelineID string, opts *PipelineStepOpts) *domain.PipelineStep {
	tb.Helper()

	step := BuildPipelineStep(pipelineID, opts)
	if err := AddPipelineStep(ctx, s, step); err != nil {
		tb.Fatalf("AddPipelineStep() error = %v", err)
	}

	return step
}

type PipelineRunOpts struct {
	ID          *string
	PipelineID  *string
	ProjectID   *string
	Status      *domain.PipelineRunStatus
	TriggeredBy *string
	Payload     json.RawMessage
}

func BuildPipelineRun(pipelineID string, opts *PipelineRunOpts) *domain.PipelineRun {
	n := nextSeq()
	wfRun := &domain.PipelineRun{
		ID:          uuid.Must(uuid.NewV7()).String(),
		PipelineID:  pipelineID,
		ProjectID:   ID(fmt.Sprintf("project-%d", n)),
		Status:      domain.WfStatusRunning,
		TriggeredBy: domain.TriggerManual,
	}

	if opts == nil {
		return wfRun
	}

	if opts.ID != nil {
		wfRun.ID = *opts.ID
	}
	if opts.PipelineID != nil {
		wfRun.PipelineID = *opts.PipelineID
	}
	if opts.ProjectID != nil {
		wfRun.ProjectID = *opts.ProjectID
	}
	if opts.Status != nil {
		wfRun.Status = *opts.Status
		if wfRun.Status == domain.WfStatusFailed {
			wfRun.FailureReason = domain.FailureReasonJobError
		}
	}
	if opts.TriggeredBy != nil {
		wfRun.TriggeredBy = *opts.TriggeredBy
	}
	if opts.Payload != nil {
		wfRun.Payload = append(json.RawMessage(nil), opts.Payload...)
	}

	return wfRun
}

func MustCreatePipelineRun(tb testing.TB, ctx context.Context, s store.Store, pipelineID string, opts *PipelineRunOpts) *domain.PipelineRun {
	tb.Helper()

	wfRun := BuildPipelineRun(pipelineID, opts)
	if err := s.CreatePipelineRun(ctx, wfRun); err != nil {
		tb.Fatalf("CreatePipelineRun() error = %v", err)
	}

	return wfRun
}

type PipelineStepRunOpts struct {
	ID             *string
	PipelineRunID  *string
	PipelineStepID *string
	StepRef        *string
	JobRunID       *string
	Status         *domain.StepRunStatus
	DepsCompleted  *int
	DepsRequired   *int
	Output         json.RawMessage
	Error          *string
}

func BuildPipelineStepRun(pipelineRunID, pipelineStepID string, opts *PipelineStepRunOpts) *domain.PipelineStepRun {
	n := nextSeq()
	sr := &domain.PipelineStepRun{
		ID:             uuid.Must(uuid.NewV7()).String(),
		PipelineRunID:  pipelineRunID,
		PipelineStepID: pipelineStepID,
		StepRef:        fmt.Sprintf("step-%d", n),
		Status:         domain.StepPending,
	}

	if opts == nil {
		return sr
	}

	if opts.ID != nil {
		sr.ID = *opts.ID
	}
	if opts.PipelineRunID != nil {
		sr.PipelineRunID = *opts.PipelineRunID
	}
	if opts.PipelineStepID != nil {
		sr.PipelineStepID = *opts.PipelineStepID
	}
	if opts.StepRef != nil {
		sr.StepRef = *opts.StepRef
	}
	if opts.JobRunID != nil {
		sr.JobRunID = *opts.JobRunID
	}
	if opts.Status != nil {
		sr.Status = *opts.Status
	}
	if opts.DepsCompleted != nil {
		sr.DepsCompleted = *opts.DepsCompleted
	}
	if opts.DepsRequired != nil {
		sr.DepsRequired = *opts.DepsRequired
	}
	if opts.Output != nil {
		sr.Output = append(json.RawMessage(nil), opts.Output...)
	}
	if opts.Error != nil {
		sr.Error = *opts.Error
	}

	return sr
}

func MustCreatePipelineStepRun(tb testing.TB, ctx context.Context, s store.Store, pipelineRunID, pipelineStepID string, opts *PipelineStepRunOpts) *domain.PipelineStepRun {
	tb.Helper()

	sr := BuildPipelineStepRun(pipelineRunID, pipelineStepID, opts)
	if err := s.CreatePipelineStepRun(ctx, sr); err != nil {
		tb.Fatalf("CreatePipelineStepRun() error = %v", err)
	}

	return sr
}

type EventOpts struct {
	ID      *string
	Type    *string
	Level   *string
	Message *string
	Data    []byte
}

func MustCreateEvent(tb testing.TB, ctx context.Context, s store.Store, runID string, opts *EventOpts) *domain.RunEvent {
	tb.Helper()

	event := &domain.RunEvent{
		ID:      uuid.Must(uuid.NewV7()).String(),
		RunID:   runID,
		Type:    domain.EventType("log"),
		Level:   "info",
		Message: "test event",
		Data:    json.RawMessage(`{}`),
	}

	if opts != nil {
		if opts.ID != nil {
			event.ID = *opts.ID
		}
		if opts.Type != nil {
			event.Type = domain.EventType(*opts.Type)
		}
		if opts.Level != nil {
			event.Level = *opts.Level
		}
		if opts.Message != nil {
			event.Message = *opts.Message
		}
		if opts.Data != nil {
			event.Data = append([]byte(nil), opts.Data...)
		}
	}

	if err := s.InsertEvent(ctx, event); err != nil {
		tb.Fatalf("InsertEvent() error = %v", err)
	}

	return event
}

func Ptr[T any](v T) *T { return new(v) }
