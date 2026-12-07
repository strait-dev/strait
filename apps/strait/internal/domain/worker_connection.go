package domain

// WorkerConnectionRef names the connection reservation one worker stream holds
// against its project's worker limit.
type WorkerConnectionRef struct {
	ProjectID     string
	ReservationID string
}
