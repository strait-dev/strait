package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// ScheduleTargetKind says what a schedule starts.
type ScheduleTargetKind string

const (
	ScheduleTargetJob      ScheduleTargetKind = "job"
	ScheduleTargetPipeline ScheduleTargetKind = "pipeline"
	ScheduleTargetWorkflow ScheduleTargetKind = "workflow"
)

// IsValid reports whether a schedule can start the kind.
func (k ScheduleTargetKind) IsValid() bool {
	switch k {
	case ScheduleTargetJob, ScheduleTargetPipeline, ScheduleTargetWorkflow:
		return true
	default:
		return false
	}
}

// Bounds of a schedule.
const (
	// MaxSchedulesPerTarget is how many schedules one job, pipeline or workflow can have.
	MaxSchedulesPerTarget = 100
	// MaxScheduleNameLength is in characters.
	MaxScheduleNameLength = 255
	// MaxSchedulePauseReasonLength is in characters.
	MaxSchedulePauseReasonLength = 1000
)

// CodeSchedulePrefix starts the name of a schedule that the customer's code declares. The code owns it whole: a sync or
// a registration of the code sets its fields again, and deletes it once the code has it no more.
const CodeSchedulePrefix = "code:"

// Reasons a schedule shows for a time it decided without a run, beside those of a trigger.rejected event.
const (
	ScheduleRefusedJobDisabled      = "job_disabled"
	ScheduleRefusedJobPaused        = "job_paused"
	ScheduleRefusedPipelineDisabled = "pipeline_disabled"
	ScheduleRefusedWorkflowDisabled = "workflow_disabled"
	ScheduleRefusedWorkflowArchived = "workflow_archived"
	ScheduleRefusedPayload          = "payload_invalid"
)

// Errors of a schedule that cannot be saved.
var (
	ErrScheduleTargetKind  = errors.New("target_kind must be job, pipeline or workflow")
	ErrScheduleName        = errors.New("name must be 1 to 255 characters without a space around it")
	ErrScheduleOverlap     = errors.New("overlap_policy must be allow, skip or cancel_running")
	ErrSchedulePayload     = errors.New("payload does not match the schema of the target")
	ErrSchedulePayloadJSON = errors.New("payload must be valid JSON")
	ErrSchedulePauseReason = errors.New("pause reason must be at most 1000 characters")
)

// Schedule starts runs of one job, pipeline or workflow at the times of a cron expression.
type Schedule struct {
	ID        string
	ProjectID string
	// EnvironmentID is the target's, or "" for a target of the whole project.
	EnvironmentID string
	TargetKind    ScheduleTargetKind
	TargetID      string
	// Name is unique among the schedules of the target.
	Name string
	Cron string
	// Timezone is "" for a schedule that follows the project's.
	Timezone      string
	OverlapPolicy CronOverlapPolicy
	// Payload is what every run of the schedule starts with. Nil is none.
	Payload json.RawMessage
	// PausedAt is set while the schedule is paused.
	PausedAt    *time.Time
	PauseReason string
	CreatedBy   string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	// NextFireAt is nil for a schedule that will not fire: it is paused, or its expression has no time left. A
	// time whose run could not be decided yet has the moment it is tried again.
	NextFireAt *time.Time
	// LastFiredAt is the last scheduled time that started a run, and LastRunID that run.
	LastFiredAt *time.Time
	LastRunID   string
	// LastRefusedAt is the last scheduled time that was decided without a run, and LastRefusedReason why.
	LastRefusedAt     *time.Time
	LastRefusedReason string
}

// IsDefault reports whether this is the schedule that follows the cron on its job or pipeline. It has the id of its
// target.
func (s *Schedule) IsDefault() bool { return s.ID != "" && s.ID == s.TargetID }

// DeclaredInCode reports whether the customer's code declares this schedule. Only the name says it, so it also holds for
// one that a person gave such a name: the next sync treats that one as the code's too.
func (s *Schedule) DeclaredInCode() bool { return strings.HasPrefix(s.Name, CodeSchedulePrefix) }

// ScheduleChange is what an update of a schedule sets. A nil field stays as it is.
type ScheduleChange struct {
	Name *string
	Cron *string
	// Timezone "" follows the project's.
	Timezone      *string
	OverlapPolicy *CronOverlapPolicy
	// Payload replaces the payload. An empty value removes it.
	Payload *json.RawMessage
}

// Apply writes the change to s.
func (c ScheduleChange) Apply(s *Schedule) {
	if c.Name != nil {
		s.Name = *c.Name
	}
	if c.Cron != nil {
		s.Cron = *c.Cron
	}
	if c.Timezone != nil {
		s.Timezone = *c.Timezone
	}
	if c.OverlapPolicy != nil {
		s.OverlapPolicy = *c.OverlapPolicy
	}
	if c.Payload != nil {
		s.Payload = bytes.Clone(*c.Payload)
	}
}

// CheckSchedule checks what a schedule can be checked for without its target or its project.
func CheckSchedule(s *Schedule) error {
	if !s.TargetKind.IsValid() {
		return ErrScheduleTargetKind
	}
	if n := utf8.RuneCountInString(s.Name); n == 0 || n > MaxScheduleNameLength || strings.TrimSpace(s.Name) != s.Name {
		return ErrScheduleName
	}
	if strings.TrimSpace(s.Cron) == "" {
		return ErrCronExpression
	}
	if err := CheckCron(s.Cron, s.Timezone); err != nil {
		return err
	}
	if err := CheckScheduleInterval(s.Cron, DefaultMinScheduleIntervalSecs*time.Second); err != nil {
		return err
	}
	if !s.OverlapPolicy.IsValid() {
		return ErrScheduleOverlap
	}
	if len(s.Payload) == 0 {
		return nil
	}
	if len(s.Payload) > InlineValueLimit {
		return &PayloadTooLargeError{Size: int64(len(s.Payload)), Limit: InlineValueLimit}
	}
	if !json.Valid(s.Payload) {
		return ErrSchedulePayloadJSON
	}
	return nil
}

// CheckSchedulePayload holds the payload of a schedule to the schema that a trigger of its target is held to. schema is
// nil for a target without one.
func CheckSchedulePayload(kind ScheduleTargetKind, schema, payload json.RawMessage) error {
	var err error
	if kind == ScheduleTargetWorkflow {
		err = CheckWorkflowInput(schema, payload)
	} else {
		err = ValidateJSONSchema(payload, schema)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSchedulePayload, err)
	}
	return nil
}
