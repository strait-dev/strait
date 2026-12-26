package domain

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// ProjectReviveWindow is how long after a project is deleted that creating a
// project with its slug brings it back.
const ProjectReviveWindow = 30 * 24 * time.Hour

// ProjectDelete is one soft delete of a project, as the database saw it.
type ProjectDelete struct {
	ProjectID string
	// OrgID is the organization's external id, empty once the project row is gone.
	OrgID     string
	DeletedAt time.Time
}

// EraseAfter is when the project can no longer be revived, and so when its
// Record can be erased.
func (d ProjectDelete) EraseAfter() time.Time {
	return d.DeletedAt.Add(ProjectReviveWindow)
}

// Defaults and bounds of project settings.
const (
	DefaultRunRetentionDays    = 30
	DefaultEventRetentionDays  = 30
	minEventRetentionDays      = 7
	maxEventRetentionDays      = 30
	MinRecordRetentionDays     = 365
	maxProjectRetentionDays    = 36500
	maxProjectDescriptionRunes = 500
	maxMinScheduleIntervalSecs = 24 * 60 * 60

	// DefaultMaxReportedCostPerRunMicroUSD is 10,000 US dollars.
	DefaultMaxReportedCostPerRunMicroUSD int64 = 10_000_000_000
	// maxReportedCostPerRunMicroUSD is one million US dollars. A larger cap would stop
	// catching mistakes of unit and let sums over many runs overflow.
	maxReportedCostPerRunMicroUSD int64 = 1_000_000_000_000

	// The defaults of max_child_runs and max_lineage_depth, which stop runs
	// from starting runs without end, and how far a project may raise them.
	DefaultMaxChildRuns    = 1000
	DefaultMaxLineageDepth = 10
	maxChildRunsSetting    = 10000
	maxLineageDepthSetting = 50

	// The defaults of the workflow limits, and the bounds a project sets them in.
	DefaultWorkflowMaxSteps           = 1000
	DefaultWorkflowMaxBranches        = 200
	DefaultWorkflowCleanupTimeoutSecs = 5 * 60
	highestWorkflowMaxSteps           = 10000
	highestWorkflowMaxBranches        = 1000
	minWorkflowCleanupTimeoutSecs     = 60
	maxWorkflowCleanupTimeoutSecs     = 60 * 60

	maxHiddenFields     = 64
	maxHiddenFieldBytes = 256
)

// ErrInvalidProjectSettings marks a settings value that is out of range.
var ErrInvalidProjectSettings = errors.New("invalid project settings")

// ProjectPreferences is the free-form part of project settings, stored as one
// jsonb value. Every field is declared here: an unknown field is refused on
// write and on read.
type ProjectPreferences struct {
	Description string `json:"description,omitempty"`
}

// Validate checks the preferences against their bounds.
func (p ProjectPreferences) Validate() error {
	if utf8.RuneCountInString(p.Description) > maxProjectDescriptionRunes {
		return fmt.Errorf("%w: description is longer than %d characters", ErrInvalidProjectSettings, maxProjectDescriptionRunes)
	}
	return nil
}

// ProjectSettings are the settings a project owner reads and changes.
type ProjectSettings struct {
	ProjectID string
	// Timezone is the zone of schedules that name none.
	Timezone string
	// RetentionRunsDays is how long a finished run is kept.
	RetentionRunsDays int
	// RetentionDeadLetterDays is how long a dead-letter run is kept. Zero keeps
	// it as long as any other finished run.
	RetentionDeadLetterDays int
	// RetentionEventsDays is how long an inbound event is kept.
	RetentionEventsDays int
	// RetentionRecordDays is how long record entries are kept, unless
	// RetentionRecordForever is set.
	RetentionRecordDays    int
	RetentionRecordForever bool
	// MinScheduleIntervalSecs is the shortest interval a schedule may have.
	MinScheduleIntervalSecs int
	// MaxKeyLifetimeDays bounds API key lifetimes; 0 means no bound.
	MaxKeyLifetimeDays int
	// MaxReportedCostPerRunMicroUSD is the most one run may report to have spent.
	MaxReportedCostPerRunMicroUSD int64
	// MaxChildRuns is the most runs one run may spawn or continue into.
	MaxChildRuns int
	// MaxLineageDepth is how far below the first run of its chain a run may be
	// created.
	MaxLineageDepth int
	// WorkflowMaxSteps is the most steps one workflow run may save.
	WorkflowMaxSteps int
	// WorkflowMaxBranches is the most branches one parallel or select of a workflow may have.
	WorkflowMaxBranches int
	// WorkflowCleanupTimeoutSecs is how long the cleanups of one workflow run may take.
	WorkflowCleanupTimeoutSecs int
	// HiddenFields are the fields whose values leave a debug bundle only as a hash, each a
	// dot-separated path of object keys. Lists on the way are passed through.
	HiddenFields []string
	Preferences  ProjectPreferences
}

// DefaultProjectSettings are the settings of a project that has changed none.
func DefaultProjectSettings(projectID string) ProjectSettings {
	return ProjectSettings{
		ProjectID:               projectID,
		Timezone:                "UTC",
		RetentionRunsDays:       DefaultRunRetentionDays,
		RetentionEventsDays:     DefaultEventRetentionDays,
		RetentionRecordDays:     MinRecordRetentionDays,
		MinScheduleIntervalSecs: DefaultMinScheduleIntervalSecs,

		MaxReportedCostPerRunMicroUSD: DefaultMaxReportedCostPerRunMicroUSD,
		MaxChildRuns:                  DefaultMaxChildRuns,
		MaxLineageDepth:               DefaultMaxLineageDepth,
		WorkflowMaxSteps:              DefaultWorkflowMaxSteps,
		WorkflowMaxBranches:           DefaultWorkflowMaxBranches,
		WorkflowCleanupTimeoutSecs:    DefaultWorkflowCleanupTimeoutSecs,
	}
}

// ProjectSettingsPatch changes the settings whose field is set.
type ProjectSettingsPatch struct {
	Timezone                   *string
	RetentionRunsDays          *int
	RetentionDeadLetterDays    *int
	RetentionEventsDays        *int
	RetentionRecordDays        *int
	RetentionRecordForever     *bool
	MinScheduleIntervalSecs    *int
	MaxKeyLifetimeDays         *int
	MaxChildRuns               *int
	MaxLineageDepth            *int
	WorkflowMaxSteps           *int
	WorkflowMaxBranches        *int
	WorkflowCleanupTimeoutSecs *int
	HiddenFields               *[]string
	Preferences                *ProjectPreferences

	MaxReportedCostPerRunMicroUSD *int64
}

// Empty reports whether the patch changes nothing.
func (p ProjectSettingsPatch) Empty() bool {
	return p == ProjectSettingsPatch{}
}

// Validate checks every set field. An empty timezone is not a zone; "Local"
// is the server's zone and is refused.
func (p ProjectSettingsPatch) Validate() error {
	if p.Timezone != nil {
		if err := ValidateTimezone(*p.Timezone); err != nil {
			return err
		}
	}
	if err := p.validateRanges(); err != nil {
		return err
	}
	if p.HiddenFields != nil {
		if err := validateHiddenFields(*p.HiddenFields); err != nil {
			return err
		}
	}
	if p.Preferences != nil {
		return p.Preferences.Validate()
	}
	return nil
}

func validateHiddenFields(paths []string) error {
	if len(paths) > maxHiddenFields {
		return fmt.Errorf("%w: hidden_fields has more than %d entries", ErrInvalidProjectSettings, maxHiddenFields)
	}
	for i, path := range paths {
		switch {
		case len(path) > maxHiddenFieldBytes:
			return fmt.Errorf("%w: hidden_fields[%d] is longer than %d bytes", ErrInvalidProjectSettings, i, maxHiddenFieldBytes)
		case !utf8.ValidString(path) || strings.ContainsFunc(path, unicode.IsControl):
			return fmt.Errorf("%w: hidden_fields[%d] is not plain text", ErrInvalidProjectSettings, i)
		case slices.Contains(strings.Split(path, "."), ""):
			return fmt.Errorf("%w: hidden_fields[%d] must be keys separated by single dots", ErrInvalidProjectSettings, i)
		case slices.Contains(paths[:i], path):
			return fmt.Errorf("%w: hidden_fields[%d] is there twice", ErrInvalidProjectSettings, i)
		}
	}
	return nil
}

// validateRanges checks each numeric setting the patch carries, in the order the
// first refusal is reported.
func (p ProjectSettingsPatch) validateRanges() error {
	return cmp.Or(
		checkSettingRange("retention_runs_days", p.RetentionRunsDays, 1, maxProjectRetentionDays),
		checkSettingRange("retention_dead_letter_days", p.RetentionDeadLetterDays, 0, maxProjectRetentionDays),
		checkSettingRange("retention_events_days", p.RetentionEventsDays, minEventRetentionDays, maxEventRetentionDays),
		checkSettingRange("retention_record_days", p.RetentionRecordDays, MinRecordRetentionDays, maxProjectRetentionDays),
		checkSettingRange("min_schedule_interval_secs", p.MinScheduleIntervalSecs, DefaultMinScheduleIntervalSecs, maxMinScheduleIntervalSecs),
		checkSettingRange("max_key_lifetime_days", p.MaxKeyLifetimeDays, 0, maxProjectRetentionDays),
		checkSettingRange("max_reported_cost_per_run_microusd", p.MaxReportedCostPerRunMicroUSD, 1, maxReportedCostPerRunMicroUSD),
		checkSettingRange("max_child_runs", p.MaxChildRuns, 1, maxChildRunsSetting),
		checkSettingRange("max_lineage_depth", p.MaxLineageDepth, 1, maxLineageDepthSetting),
		checkSettingRange("workflow_max_steps", p.WorkflowMaxSteps, 1, highestWorkflowMaxSteps),
		checkSettingRange("workflow_max_branches", p.WorkflowMaxBranches, 1, highestWorkflowMaxBranches),
		checkSettingRange("workflow_cleanup_timeout_secs", p.WorkflowCleanupTimeoutSecs, minWorkflowCleanupTimeoutSecs, maxWorkflowCleanupTimeoutSecs),
	)
}

func checkSettingRange[T int | int64](name string, value *T, low, high T) error {
	if value == nil || (*value >= low && *value <= high) {
		return nil
	}
	return fmt.Errorf("%w: %s must be between %d and %d", ErrInvalidProjectSettings, name, low, high)
}

// WorkflowLimits are the limits a project puts on each of its workflow runs.
type WorkflowLimits struct {
	// Steps is the most steps one run may save.
	Steps int
	// Branches is the most branches one parallel or select may have.
	Branches int
	// Cleanup is how long the cleanups of one run may take.
	Cleanup time.Duration
}

// DefaultWorkflowLimits are the limits of a project that has changed none.
func DefaultWorkflowLimits() WorkflowLimits {
	return WorkflowLimits{
		Steps: DefaultWorkflowMaxSteps, Branches: DefaultWorkflowMaxBranches, Cleanup: DefaultWorkflowCleanupTimeoutSecs * time.Second,
	}
}

// ValidateTimezone accepts an IANA zone name or "UTC".
func ValidateTimezone(name string) error {
	if name == "" || name == "Local" {
		return fmt.Errorf("%w: unknown timezone %q", ErrInvalidProjectSettings, name)
	}
	if _, err := time.LoadLocation(name); err != nil {
		return fmt.Errorf("%w: unknown timezone %q", ErrInvalidProjectSettings, name)
	}
	return nil
}

// RecordRetention is how long a project keeps record entries.
type RecordRetention struct {
	Days    int
	Forever bool
}

// ConnectionState is the state of a connection's tokens.
type ConnectionState string

const (
	ConnectionActive  ConnectionState = "active"
	ConnectionExpired ConnectionState = "expired"
	ConnectionRevoked ConnectionState = "revoked"
)

// Connection is an account at an outside provider that one environment may act
// as. Its tokens are sealed.
type Connection struct {
	ID                string          `json:"id"`
	ProjectID         string          `json:"project_id"`
	EnvironmentID     string          `json:"environment_id"`
	Provider          string          `json:"provider"`
	Label             string          `json:"label,omitempty"`
	ExternalAccountID string          `json:"external_account_id"`
	Scopes            []string        `json:"scopes,omitempty"`
	State             ConnectionState `json:"state"`
	// Tokens is the sealed envelope. It is empty once the connection is
	// revoked, and on every read that does not ask for tokens.
	Tokens     SealedValue `json:"-"`
	KeyVersion string      `json:"key_version,omitempty"`
	ExpiresAt  *time.Time  `json:"expires_at,omitempty"`
	RevokedAt  *time.Time  `json:"revoked_at,omitempty"`
	CreatedBy  string      `json:"created_by,omitempty"`
	CreatedAt  time.Time   `json:"created_at"`
	UpdatedAt  time.Time   `json:"updated_at"`
}

// PauseReasonEnvironmentArchived is the pause reason of a job whose environment
// is archived.
const PauseReasonEnvironmentArchived = "environment archived"

// EnvironmentArchived reports whether the job is paused because its environment
// is archived, which refuses new runs on every path.
func (j *Job) EnvironmentArchived() bool {
	return j.Paused && j.PauseReason == PauseReasonEnvironmentArchived
}

// SecretValue is a secret in the clear, on its way into or out of the store. It
// holds its bytes like a SealedValue, so it never prints or marshals them.
type SecretValue struct{ SealedValue }

// NewSecretValue copies value into a SecretValue.
func NewSecretValue(value []byte) SecretValue {
	return SecretValue{SealedValue: NewSealedValue(value)}
}

// RevealString returns the secret as a string. Converting the held bytes copies
// them once into immutable string storage, so the result never aliases a slice
// a caller could mutate. A zero SecretValue reveals as an empty string.
func (s SecretValue) RevealString() string {
	if s.secret == nil {
		return ""
	}
	return string(**s.secret)
}
