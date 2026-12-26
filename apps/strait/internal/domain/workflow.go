package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// Limits of a code-first workflow, as apps/strait/protocol/workflow/v1/limits.json has them.
const (
	MaxWorkflowsPerRegistration   = 100
	MaxCodeVersionLength          = 128
	MaxWorkflowSlugLength         = 255
	MaxWorkflowDescriptionLength  = 4096
	MaxWorkflowAttempts           = 100
	MaxWorkflowRunTimeout         = 30 * 24 * time.Hour
	MaxWorkflowCallTimeout        = 24 * time.Hour
	MinWorkflowTimeout            = time.Second
	MinWorkflowSigningSecretBytes = 32
	MaxWorkflowSigningSecretBytes = 4096
	MaxWorkflowEventKeyLength     = 512

	// WorkflowSecretOverlap is how long calls carry both signatures after a rotation.
	WorkflowSecretOverlap = 24 * time.Hour
	// DefaultWorkflowAttempts is how many calls in a row may fail and save nothing, where the version does
	// not say.
	DefaultWorkflowAttempts = 3
	// DefaultWorkflowUnreachedAttempts is that number while the app cannot be reached, where the version has no
	// retry policy: with the default delays the last call is about 8 and a half minutes after the first, so a
	// restart or a deploy of the app ends no run.
	DefaultWorkflowUnreachedAttempts = 10
)

// VersionGonePolicy is what a run does when the code of its version is no longer where it is called.
type VersionGonePolicy string

// The policies. A run that moves on is checked against the steps it has saved.
const (
	VersionGoneMoveOn VersionGonePolicy = "move_on"
	VersionGoneHold   VersionGonePolicy = "hold"
)

var versionGonePolicies = []VersionGonePolicy{VersionGoneMoveOn, VersionGoneHold}

// Valid reports whether p is one of the policies.
func (p VersionGonePolicy) Valid() bool { return slices.Contains(versionGonePolicies, p) }

// Workflow is a code-first workflow. Registrations make it; of the fields of WorkflowSettings, a registration
// sets only VersionGone, and only when it names one.
type Workflow struct {
	WorkflowSettings

	ID            string
	ProjectID     string
	EnvironmentID string
	Slug          string
	ArchivedAt    *time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
	// Current is the version new runs start on.
	Current WorkflowVersion
}

// WorkflowSettings are the choices of a project about one workflow.
type WorkflowSettings struct {
	Enabled     bool
	VersionGone VersionGonePolicy
	// MaxConcurrency and MaxConcurrencyPerKey are 0 for no limit.
	MaxConcurrency       int
	MaxConcurrencyPerKey int
}

// WorkflowDefinition is what one code version says about one workflow. It never changes.
type WorkflowDefinition struct {
	Name        string
	Description string
	// InputSchema is a JSON Schema, or nil to accept any input.
	InputSchema json.RawMessage
	// Retry is the retry policy as it was sent, with the number of tries, or nil for the defaults.
	Retry json.RawMessage
	// MaxAttempts is how many calls in a row may fail and save nothing.
	MaxAttempts int
	// Budget, Timeout and RunTimeout are 0 for the default of the server.
	Budget, Timeout, RunTimeout time.Duration
}

// WorkflowVersion is one code version of one workflow.
type WorkflowVersion struct {
	ID          string
	WorkflowID  string
	CodeVersion string
	Definition  WorkflowDefinition
	// Hash names the definition: two definitions with one hash are the same.
	Hash   [sha256.Size]byte
	Target WorkflowTarget
	// Protocol and the SDK fields are those of the last registration that changed the target.
	Protocol, SDKName, SDKVersion string
	CreatedAt                     time.Time
}

// WorkflowTarget is where a version runs. Mode http has an endpoint, and mode worker a queue.
type WorkflowTarget struct {
	Mode       ExecutionMode
	EndpointID string
	URL        string
	Queue      string
}

// WorkflowEndpoint is one address that runs workflows. It never holds the secrets.
type WorkflowEndpoint struct {
	ID        string
	URL       string
	CreatedAt time.Time
	RotatedAt *time.Time
	// PreviousSecretUntil is when the secret before the current one stops signing, or nil with none.
	PreviousSecretUntil *time.Time
}

// StepType is what a step of a workflow does.
type StepType string

// The step types of protocol 1.0.
const (
	StepTypeRun          StepType = "run"
	StepTypeSleep        StepType = "sleep"
	StepTypeSleepUntil   StepType = "sleep_until"
	StepTypeWaitForEvent StepType = "wait_for_event"
	StepTypeInvoke       StepType = "invoke"
	StepTypeSelect       StepType = "select"
	StepTypeRace         StepType = "race"
	StepTypeAll          StepType = "all"
	StepTypePatched      StepType = "patched"
	StepTypeDefer        StepType = "defer"
	StepTypeCleanup      StepType = "cleanup"
)

var stepTypes = []StepType{
	StepTypeRun, StepTypeSleep, StepTypeSleepUntil, StepTypeWaitForEvent, StepTypeInvoke, StepTypeSelect, StepTypeRace,
	StepTypeAll, StepTypePatched, StepTypeDefer, StepTypeCleanup,
}

// StepTypes returns every step type.
func StepTypes() []StepType { return slices.Clone(stepTypes) }

// Valid reports whether t is a step type Strait knows.
func (t StepType) Valid() bool { return slices.Contains(stepTypes, t) }

const stepKeyDomain = "strait.workflow.step-key.v1"

// StepKey names a step inside its run: the first 16 bytes of a SHA-256 over the branch path, the name and the
// counter. Each part has its length in front, so no two steps share an input. On the wire it is 32 hex
// digits with no hyphens; as a uuid it is only a 16 byte value, with no version.
func StepKey(branch, name string, counter int) uuid.UUID {
	hashed := make([]byte, 0, len(stepKeyDomain)+len(branch)+len(name)+64) // Room for the lengths and the counter.
	for _, part := range [...]string{stepKeyDomain, branch, name, strconv.Itoa(counter)} {
		hashed = binary.BigEndian.AppendUint64(hashed, uint64(len(part)))
		hashed = append(hashed, part...)
	}
	sum := sha256.Sum256(hashed)
	return uuid.UUID(sum[:16])
}
