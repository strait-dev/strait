package domain

// WorkerConnectionRef names the connection reservation one worker stream holds
// against the stream limits of its project and of its API key.
type WorkerConnectionRef struct {
	ProjectID     string
	APIKeyID      string
	ReservationID string
}

// WorkerConnection is what a worker stream gets with its reservation.
type WorkerConnection struct {
	// Release gives the slot back. Calling it again does nothing.
	Release func()
	// MessagesPerSecond is the message limit of the stream now; zero is no limit.
	// The stream asks for every message it counts, so an answer does no I/O.
	MessagesPerSecond func() int64
}

// MessageBurstSeconds is how many seconds of its rate a message or callback
// bucket holds when it is full.
const MessageBurstSeconds = 2

// GatewayLimitSettings are the gateway limits a project has in its settings.
// Zero means the settings name none, never that there is no limit.
type GatewayLimitSettings struct {
	MaxWorkers              int64
	MaxWorkersPerKey        int64
	WorkerMessagesPerSecond int64
	ServeCallbacksPerSecond int64
}
