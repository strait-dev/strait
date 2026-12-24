package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

const tagSchedules = "Schedules"

const resourceSchedule = "schedule"

// scheduleStore is what the schedule routes need of the store. Each write keeps a bundle out of the project by itself.
type scheduleStore interface {
	CreateSchedule(ctx context.Context, scope store.TenantScope, schedule *domain.Schedule) error
	GetSchedule(ctx context.Context, scope store.TenantScope, id string) (*domain.Schedule, error)
	ListSchedules(ctx context.Context, scope store.TenantScope, filter store.ScheduleFilter, limit int, cursor *domain.PageCursor) ([]domain.Schedule, error)
	UpdateSchedule(ctx context.Context, scope store.TenantScope, id string, change domain.ScheduleChange) (*domain.Schedule, error)
	PauseSchedule(ctx context.Context, scope store.TenantScope, id, reason string) (*domain.Schedule, error)
	ResumeSchedule(ctx context.Context, scope store.TenantScope, id string) (*domain.Schedule, error)
	DeleteSchedule(ctx context.Context, scope store.TenantScope, id string) error
}

var _ scheduleStore = (*store.Queries)(nil)

// schedulesAPI is the schedules of a project. What starts a target asks for the permission to trigger it: a caller
// who may not start a job does not get there by a schedule (P7-D22).
type schedulesAPI struct{ s *Server }

//nolint:maintidx // It is the list of the routes of schedules.
func (a schedulesAPI) register(t *Table) {
	Add(t, Op[listSchedulesInput, listSchedulesOutput]{
		ID: "list-schedules", Method: http.MethodGet, Path: "/v2/schedules",
		Summary: "List schedules", Tag: tagSchedules,
		Description: "Returns the schedules of the project, newest first, with when each fires next and what came of its last times. An API key bound to one environment sees the schedules of that environment.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.list,
	})

	Add(t, Op[createScheduleInput, scheduleOutput]{
		ID: "create-schedule", Method: http.MethodPost, Path: "/v2/schedules",
		Summary: "Create a schedule", Tag: tagSchedules,
		Description: "Creates a schedule that starts a job, a pipeline or a workflow at the times of a cron expression. It also needs the permission to trigger the target, and the payload must match the schema of the target. A target can have 100 schedules. A project at its cron_schedules limit gets 429.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodePayloadTooLarge, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.create,
	})

	Add(t, Op[scheduleInput, scheduleOutput]{
		ID: "get-schedule", Method: http.MethodGet, Path: pathSchedule,
		Summary: "Get a schedule", Tag: tagSchedules,
		Plane: PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.get,
	})

	Add(t, Op[updateScheduleInput, scheduleOutput]{
		ID: "update-schedule", Method: http.MethodPatch, Path: pathSchedule,
		Summary: "Change a schedule", Tag: tagSchedules,
		Description: "Changes the fields that are sent. The target stays: make another schedule for another target. A new expression or time zone counts from now. A schedule that your code declares takes the values of the code again at the next deploy. It also needs the permission to trigger the target.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodePayloadTooLarge, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.update,
	})

	Add(t, Op[scheduleInput, struct{}]{
		ID: "delete-schedule", Method: http.MethodDelete, Path: pathSchedule,
		Summary: "Delete a schedule", Tag: tagSchedules,
		Description: "Deletes a schedule. No run of it starts after the answer. The runs it started stay and go on naming it.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.remove,
	})

	Add(t, Op[pauseScheduleInput, scheduleOutput]{
		ID: "pause-schedule", Method: http.MethodPost, Path: pathSchedule + "/pause",
		Summary: "Pause a schedule", Tag: tagSchedules,
		Description: "Stops a schedule. No run of it starts after the answer. A schedule that is paused keeps the time of its pause and takes the new reason.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.pause,
	})

	Add(t, Op[scheduleInput, scheduleOutput]{
		ID: "resume-schedule", Method: http.MethodPost, Path: pathSchedule + "/resume",
		Summary: "Resume a schedule", Tag: tagSchedules,
		Description: "Lets a paused schedule fire again, from its next time on: the times of the pause are not made up for. It also needs the permission to trigger the target.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSchedulesWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.resume,
	})
}

// ScheduleResponse is a schedule as the API shows it.
type ScheduleResponse struct {
	ID            string                   `json:"id"`
	ProjectID     string                   `json:"project_id"`
	EnvironmentID string                   `json:"environment_id,omitempty" doc:"The environment of the target. Absent for a target of the whole project."`
	Target        Target                   `json:"target"`
	Name          string                   `json:"name" doc:"Unique among the schedules of the target."`
	InCode        bool                     `json:"declared_in_code" doc:"True for a schedule that your code declares: its name starts with code:. A deploy that registers the code sets its cron, time zone, overlap policy and payload again. It leaves a pause as it is."`
	Cron          string                   `json:"cron"`
	Timezone      string                   `json:"timezone" doc:"Empty follows the time zone of the project."`
	OverlapPolicy domain.CronOverlapPolicy `json:"overlap_policy" enum:"allow,skip,cancel_running" doc:"What a time does while a run of the one before goes on."`
	Payload       json.RawMessage          `json:"payload,omitempty" doc:"What every run of the schedule starts with."`
	PausedAt      *time.Time               `json:"paused_at" doc:"Null for a schedule that is not paused."`
	PauseReason   string                   `json:"pause_reason,omitempty"`
	CreatedBy     string                   `json:"created_by,omitempty"`
	CreatedAt     time.Time                `json:"created_at"`
	UpdatedAt     time.Time                `json:"updated_at"`

	NextFireAt        *time.Time `json:"next_fire_at" doc:"Null for a schedule that will not fire."`
	LastFiredAt       *time.Time `json:"last_fired_at" doc:"The last time that started a run, or null."`
	LastRunID         *string    `json:"last_run_id" doc:"The run of last_fired_at, or null."`
	LastRefusedAt     *time.Time `json:"last_refused_at" doc:"The last time that started no run, or null."`
	LastRefusedReason string     `json:"last_refused_reason,omitempty" doc:"Why last_refused_at started no run, such as job_disabled or limit_exceeded."`
}

type scheduleOutput struct{ Body *ScheduleResponse }

type scheduleInput struct {
	ID string `path:"schedule_id"`
}

type listSchedulesInput struct {
	Kind     string `query:"kind" enum:"job,pipeline,workflow" doc:"Only the schedules of one kind of target"`
	TargetID string `query:"target_id" doc:"Only the schedules of one job, pipeline or workflow"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

type listSchedulesOutput struct{ Body Page[*ScheduleResponse] }

// CreateScheduleRequest is the body of a new schedule.
type CreateScheduleRequest struct {
	Target        Target                   `json:"target"`
	Name          string                   `json:"name" validate:"required" maxLength:"255" doc:"Unique among the schedules of the target. The start code: is for the schedules that your code declares: a sync deletes one that the code does not have."`
	Cron          string                   `json:"cron" validate:"required" doc:"Five fields, or a word such as @hourly."`
	Timezone      string                   `json:"timezone,omitempty" doc:"An IANA name. Empty follows the time zone of the project."`
	OverlapPolicy domain.CronOverlapPolicy `json:"overlap_policy,omitempty" enum:"allow,skip,cancel_running" doc:"allow when it is left out."`
	Payload       json.RawMessage          `json:"payload,omitempty" doc:"What every run of the schedule starts with, at most 256 KiB."`
}

type createScheduleInput struct{ Body CreateScheduleRequest }

// UpdateScheduleRequest is the body of a change. A field that is left out stays, and null clears one that may be empty.
type UpdateScheduleRequest struct {
	Name          *string                   `json:"name,omitempty" patch:"set" maxLength:"255"`
	Cron          *string                   `json:"cron,omitempty" patch:"set"`
	Timezone      *string                   `json:"timezone,omitempty" doc:"Empty or null follows the time zone of the project."`
	OverlapPolicy *domain.CronOverlapPolicy `json:"overlap_policy,omitempty" patch:"set" enum:"allow,skip,cancel_running"`
	Payload       *json.RawMessage          `json:"payload,omitempty" doc:"Replaces the payload. Null removes it."`
}

type updateScheduleInput struct {
	ID   string `path:"schedule_id"`
	Body UpdateScheduleRequest
}

// PauseScheduleRequest is the body of a pause.
type PauseScheduleRequest struct {
	Reason string `json:"reason,omitempty" maxLength:"1000"`
}

type pauseScheduleInput struct {
	ID   string `path:"schedule_id"`
	Body PauseScheduleRequest
}

func scheduleResponse(s *domain.Schedule) *ScheduleResponse {
	return &ScheduleResponse{
		ID: s.ID, ProjectID: s.ProjectID,
		EnvironmentID: s.EnvironmentID, Target: targetOf(string(s.TargetKind), s.TargetID),
		Name: s.Name, InCode: s.DeclaredInCode(), Cron: s.Cron, Timezone: s.Timezone, OverlapPolicy: s.OverlapPolicy, Payload: s.Payload,
		PausedAt: s.PausedAt, PauseReason: s.PauseReason, CreatedBy: s.CreatedBy, CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt,
		NextFireAt: s.NextFireAt, LastFiredAt: s.LastFiredAt, LastRunID: textOrNil(s.LastRunID),
		LastRefusedAt: s.LastRefusedAt, LastRefusedReason: s.LastRefusedReason,
	}
}

func (a schedulesAPI) list(ctx context.Context, input *listSchedulesInput) (*listSchedulesOutput, error) {
	schedules, scope, err := areaRead[scheduleStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	kind, targetID, err := targetFilter(input.Kind, input.TargetID)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	filter := store.ScheduleFilter{TargetKind: domain.ScheduleTargetKind(kind), TargetID: targetID}
	page, err := schedules.ListSchedules(ctx, scope, filter, limit+1, cursor) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, scheduleError(err, "failed to list schedules")
	}
	return &listSchedulesOutput{Body: pageOf(page, limit, scheduleResponse, func(s *domain.Schedule) string {
		return rowCursor(s.CreatedAt, s.ID)
	})}, nil
}

func (a schedulesAPI) get(ctx context.Context, input *scheduleInput) (*scheduleOutput, error) {
	schedule, err := a.find(ctx, input.ID)
	if err != nil {
		return nil, err
	}
	return &scheduleOutput{Body: scheduleResponse(schedule)}, nil
}

func (a schedulesAPI) create(ctx context.Context, input *createScheduleInput) (*scheduleOutput, error) {
	req := &input.Body
	if err := req.Target.check(); err != nil {
		return nil, err
	}
	targetID := req.Target.ID
	if err := checkSchedulePayloadSize(req.Payload); err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := requireLaterStart(ctx, a.s, req.Target.Kind, targetID, scheduleTargetMissing); err != nil {
		return nil, err
	}
	if err := a.s.admitCreate(ctx, scope.ProjectID(), usage.LimitCronSchedules); err != nil {
		return nil, err
	}
	schedule := &domain.Schedule{
		TargetKind: domain.ScheduleTargetKind(req.Target.Kind), TargetID: targetID, Name: req.Name, Cron: req.Cron,
		Timezone: req.Timezone, OverlapPolicy: req.OverlapPolicy, Payload: noJSONNull(req.Payload), CreatedBy: actorFromContext(ctx),
	}
	details := scheduleDetails(schedule)
	details[fieldCron] = schedule.Cron
	entry := auditEntry{action: domain.AuditActionScheduleCreated, resource: resourceSchedule, id: &schedule.ID, details: details}
	err = writeRecorded(ctx, a.s, entry, func(schedules scheduleStore) (bool, error) {
		return true, schedules.CreateSchedule(ctx, scope, schedule)
	})
	if err != nil {
		return nil, scheduleError(err, "failed to create schedule")
	}
	return &scheduleOutput{Body: scheduleResponse(schedule)}, nil
}

func (a schedulesAPI) update(ctx context.Context, input *updateScheduleInput) (*scheduleOutput, error) {
	req := &input.Body
	change := domain.ScheduleChange{
		Name: req.Name, Cron: req.Cron, Timezone: req.Timezone, OverlapPolicy: req.OverlapPolicy, Payload: req.Payload,
	}
	if req.Payload != nil {
		if err := checkSchedulePayloadSize(*req.Payload); err != nil {
			return nil, err
		}
	}
	details := map[string]any{}
	return a.change(ctx, input.ID, true, auditEntry{action: domain.AuditActionScheduleUpdated, details: details},
		func(schedules scheduleStore, scope store.TenantScope, before *domain.Schedule) (*domain.Schedule, error) {
			fields := changedScheduleFields(before, change)
			if len(fields) == 0 {
				return nil, errUnchanged
			}
			details[fieldChangedFields] = fields
			return schedules.UpdateSchedule(ctx, scope, input.ID, change)
		})
}

func (a schedulesAPI) pause(ctx context.Context, input *pauseScheduleInput) (*scheduleOutput, error) {
	details := map[string]any{}
	if input.Body.Reason != "" {
		details[fieldReason] = input.Body.Reason
	}
	return a.change(ctx, input.ID, false, auditEntry{action: domain.AuditActionSchedulePaused, details: details},
		func(schedules scheduleStore, scope store.TenantScope, before *domain.Schedule) (*domain.Schedule, error) {
			if before.PausedAt != nil && before.PauseReason == input.Body.Reason {
				return nil, errUnchanged
			}
			return schedules.PauseSchedule(ctx, scope, input.ID, input.Body.Reason)
		})
}

func (a schedulesAPI) resume(ctx context.Context, input *scheduleInput) (*scheduleOutput, error) {
	return a.change(ctx, input.ID, true, auditEntry{action: domain.AuditActionScheduleResumed},
		func(schedules scheduleStore, scope store.TenantScope, before *domain.Schedule) (*domain.Schedule, error) {
			if before.PausedAt == nil {
				return nil, errUnchanged
			}
			return schedules.ResumeSchedule(ctx, scope, input.ID)
		})
}

func (a schedulesAPI) remove(ctx context.Context, input *scheduleInput) (*struct{}, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	schedule, err := a.find(ctx, input.ID)
	if err != nil {
		return nil, err
	}
	entry := auditEntry{action: domain.AuditActionScheduleDeleted, resource: resourceSchedule, id: &input.ID, details: scheduleDetails(schedule)}
	err = writeRecorded(ctx, a.s, entry, func(schedules scheduleStore) (bool, error) {
		return true, schedules.DeleteSchedule(ctx, scope, input.ID)
	})
	if err != nil {
		return nil, scheduleError(err, "failed to delete schedule")
	}
	return noBody[struct{}]()
}

// find returns a schedule of the project and the environment of the caller.
func (a schedulesAPI) find(ctx context.Context, id string) (*domain.Schedule, error) {
	schedules, scope, err := areaRead[scheduleStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	schedule, err := schedules.GetSchedule(ctx, scope, id) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, scheduleError(err, "failed to get schedule")
	}
	if requireProjectMatch(ctx, schedule.ProjectID) != nil || requireEnvironmentMatch(ctx, schedule.EnvironmentID) != nil {
		return nil, huma.Error404NotFound(messageScheduleNotFound)
	}
	return schedule, nil
}

// change runs one change of a schedule that exists. starts marks one after which it may start its target, which asks
// for what starting it now asks for. A change that reports errUnchanged answers the schedule as it was, and leaves no entry.
func (a schedulesAPI) change(ctx context.Context, id string, starts bool, entry auditEntry,
	change func(scheduleStore, store.TenantScope, *domain.Schedule) (*domain.Schedule, error),
) (*scheduleOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	schedule, err := a.find(ctx, id)
	if err != nil {
		return nil, err
	}
	if starts {
		if err := requireLaterStart(ctx, a.s, domain.RunKind(schedule.TargetKind), schedule.TargetID, scheduleTargetMissing); err != nil {
			return nil, err
		}
	}
	entry.resource, entry.id = resourceSchedule, &id
	err = writeRecorded(ctx, a.s, entry, func(schedules scheduleStore) (bool, error) {
		changed, err := change(schedules, scope, schedule)
		if errors.Is(err, errUnchanged) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		schedule = changed
		return true, nil
	})
	if err != nil {
		return nil, scheduleError(err, "failed to change schedule")
	}
	return &scheduleOutput{Body: scheduleResponse(schedule)}, nil
}

// checkSchedulePayloadSize refuses a large payload before anything is read for it, as the store would later.
func checkSchedulePayloadSize(payload json.RawMessage) error {
	if len(payload) <= domain.InlineValueLimit {
		return nil
	}
	return internalError("failed to check the payload", &domain.PayloadTooLargeError{Size: int64(len(payload)), Limit: domain.InlineValueLimit})
}

func scheduleDetails(s *domain.Schedule) map[string]any {
	return map[string]any{"target_kind": string(s.TargetKind), fieldTargetID: s.TargetID, fieldName: s.Name}
}

// changedScheduleFields names the fields that change sets to another value than they have.
func changedScheduleFields(before *domain.Schedule, change domain.ScheduleChange) []string {
	after := *before
	change.Apply(&after)
	var fields []string
	for _, field := range []struct {
		name string
		same bool
	}{
		{fieldName, after.Name == before.Name},
		{fieldCron, after.Cron == before.Cron},
		{fieldTimezone, after.Timezone == before.Timezone},
		{"overlap_policy", after.OverlapPolicy == before.OverlapPolicy},
		{"payload", sameJSON(after.Payload, before.Payload)},
	} {
		if !field.same {
			fields = append(fields, field.name)
		}
	}
	return fields
}

const (
	messageScheduleNotFound = "schedule not found"
	scheduleTargetMissing   = "schedule target not found"
)

func scheduleError(err error, failed string) error {
	switch {
	case errors.Is(err, store.ErrScheduleNotFound):
		return huma.Error404NotFound(messageScheduleNotFound)
	case errors.Is(err, store.ErrScheduleTargetNotFound):
		return huma.Error404NotFound(scheduleTargetMissing)
	case errors.Is(err, store.ErrScheduleNameTaken):
		return huma.Error409Conflict("the target already has a schedule with this name")
	case errors.Is(err, store.ErrScheduleLimit):
		return huma.Error409Conflict("the target has too many schedules: it can have 100")
	default:
		return internalError(failed, withoutOperation(err))
	}
}
