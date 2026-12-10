package domain

// The values a state column may hold. Each list is compared with the column's
// CHECK constraint, so a value added here needs the matching schema change.

// CanaryStatus is where a canary deployment is in its life.
type CanaryStatus string

const (
	CanaryActive      CanaryStatus = "active"
	CanaryPromoting   CanaryStatus = "promoting"
	CanaryRollingBack CanaryStatus = "rolling_back"
	CanaryCompleted   CanaryStatus = "completed"
	CanaryRolledBack  CanaryStatus = "rolled_back"
)

// CanaryStatuses returns every canary status.
func CanaryStatuses() []CanaryStatus {
	return []CanaryStatus{CanaryActive, CanaryPromoting, CanaryRollingBack, CanaryCompleted, CanaryRolledBack}
}

// IdempotencyKeyStatus is the stored state of a request's idempotency key.
type IdempotencyKeyStatus string

const (
	IdempotencyKeyPending   IdempotencyKeyStatus = "pending"
	IdempotencyKeyCompleted IdempotencyKeyStatus = "completed"
)

// IdempotencyKeyStatuses returns every stored idempotency key status.
func IdempotencyKeyStatuses() []IdempotencyKeyStatus {
	return []IdempotencyKeyStatus{IdempotencyKeyPending, IdempotencyKeyCompleted}
}

// CircuitStates returns every endpoint circuit state.
func CircuitStates() []CircuitState {
	return []CircuitState{CircuitStateClosed, CircuitStateOpen, CircuitStateHalfOpen}
}

// ConnectionStates returns every connection state.
func ConnectionStates() []ConnectionState {
	return []ConnectionState{ConnectionActive, ConnectionExpired, ConnectionRevoked}
}

// DeploymentVersionStatuses returns every deployment version status.
func DeploymentVersionStatuses() []DeploymentVersionStatus {
	return []DeploymentVersionStatus{
		DeploymentVersionStatusDraft, DeploymentVersionStatusFinalized, DeploymentVersionStatusPromoted,
	}
}

// WorkerStatuses returns every worker status.
func WorkerStatuses() []WorkerStatus {
	return []WorkerStatus{WorkerStatusActive, WorkerStatusDraining, WorkerStatusOffline}
}

// WorkerTaskStatuses returns every worker task status.
func WorkerTaskStatuses() []WorkerTaskStatus {
	return []WorkerTaskStatus{
		WorkerTaskStatusAssigned, WorkerTaskStatusAccepted, WorkerTaskStatusResultReceived,
		WorkerTaskStatusFinalizing, WorkerTaskStatusCompleted, WorkerTaskStatusFailed,
	}
}

// DeviceCodeStatus is where a CLI device sign-in is.
type DeviceCodeStatus string

const (
	DeviceCodePending  DeviceCodeStatus = "pending"
	DeviceCodeApproved DeviceCodeStatus = "approved"
	DeviceCodeUsed     DeviceCodeStatus = "used"
	DeviceCodeExpired  DeviceCodeStatus = "expired"
)

// DeviceCodeStatuses returns every device code status.
func DeviceCodeStatuses() []DeviceCodeStatus {
	return []DeviceCodeStatus{DeviceCodePending, DeviceCodeApproved, DeviceCodeUsed, DeviceCodeExpired}
}

// OutboxClaimStatus is where the claim of an enqueue outbox row is.
type OutboxClaimStatus string

const (
	OutboxClaimReady  OutboxClaimStatus = "ready"
	OutboxClaimLeased OutboxClaimStatus = "leased"
	OutboxClaimAcked  OutboxClaimStatus = "acked"
)

// OutboxClaimStatuses returns every outbox claim status.
func OutboxClaimStatuses() []OutboxClaimStatus {
	return []OutboxClaimStatus{OutboxClaimReady, OutboxClaimLeased, OutboxClaimAcked}
}

// AttemptOutcome is how a finished attempt ended. A running attempt has none.
type AttemptOutcome string

const (
	AttemptSucceeded AttemptOutcome = "succeeded"
	AttemptFailed    AttemptOutcome = "failed"
	AttemptTimedOut  AttemptOutcome = "timed_out"
	AttemptCanceled  AttemptOutcome = "canceled"
)

// AttemptOutcomes returns every attempt outcome.
func AttemptOutcomes() []AttemptOutcome {
	return []AttemptOutcome{AttemptSucceeded, AttemptFailed, AttemptTimedOut, AttemptCanceled}
}

// RunStatsOutcome is how a finished run is counted in the job statistics.
type RunStatsOutcome string

const (
	RunStatsCompleted RunStatsOutcome = "completed"
	RunStatsFailed    RunStatsOutcome = "failed"
	RunStatsTimedOut  RunStatsOutcome = "timed_out"
	RunStatsCrashed   RunStatsOutcome = "crashed"
	RunStatsCanceled  RunStatsOutcome = "canceled"
	RunStatsExpired   RunStatsOutcome = "expired"
)

// RunStatsOutcomes returns every run statistics outcome.
func RunStatsOutcomes() []RunStatsOutcome {
	return []RunStatsOutcome{
		RunStatsCompleted, RunStatsFailed, RunStatsTimedOut, RunStatsCrashed, RunStatsCanceled, RunStatsExpired,
	}
}
