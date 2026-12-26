package domain

import "time"

// Drain types: the shape of a log drain's requests.
const (
	LogDrainTypeHTTP    = "http"
	LogDrainTypeDatadog = "datadog"
	LogDrainTypeSplunk  = "splunk"
)

// LogDrainTypes returns every drain type.
func LogDrainTypes() []string {
	return []string{LogDrainTypeHTTP, LogDrainTypeDatadog, LogDrainTypeSplunk}
}

// LogDrainAuthToken is the auth type of a Datadog or Splunk drain: the token of its auth config goes into the
// header the vendor reads.
const LogDrainAuthToken = "token"

// LogDrainAuthHeader is the auth type that sends each entry of the auth config as a header.
const LogDrainAuthHeader = "header"

// LogDrainRetention is how long the feed keeps a finished run for a drain that is off, or that works and has
// fallen behind.
const LogDrainRetention = 7 * 24 * time.Hour

// LogDrainStopAfter is how long a drain may fail before Strait turns it off.
const LogDrainStopAfter = 7 * 24 * time.Hour

// LogDrainState says what a log drain is doing.
type LogDrainState string

const (
	// LogDrainActive is a drain that is on and whose last send did not fail.
	LogDrainActive LogDrainState = "active"
	// LogDrainFailing is a drain that is on and whose sends fail. Strait tries again.
	LogDrainFailing LogDrainState = "failing"
	// LogDrainStopped is a drain Strait turned off because it failed for LogDrainStopAfter.
	LogDrainStopped LogDrainState = "stopped"
	// LogDrainDisabled is a drain a person turned off.
	LogDrainDisabled LogDrainState = "disabled"
)

// LogDrainHealth is what the API shows of a drain's deliveries.
type LogDrainHealth struct {
	State LogDrainState `json:"state" enum:"active,failing,stopped,disabled" doc:"active: on, and the last send did not fail. failing: on, and sends fail. stopped: Strait turned it off because it failed for 7 days; set enabled to true to turn it on again. disabled: a person turned it off."`
	// LastError never carries the endpoint's URL, an address it resolves to, or its answer's body.
	LastError    string     `json:"last_error,omitempty" doc:"Why the last refused or failed send did not succeed. It stays after the drain works again."`
	LastErrorAt  *time.Time `json:"last_error_at,omitempty"`
	FailingSince *time.Time `json:"failing_since,omitempty" doc:"When sends began to fail. Time the drain waited for Strait moves it forward."`
	StopsAt      *time.Time `json:"stops_at,omitempty" doc:"When Strait turns the drain off if it keeps failing."`
	StoppedAt    *time.Time `json:"stopped_at,omitempty" doc:"When Strait turned the drain off."`
}

// Settle fills in the fields that follow from the others.
func (h *LogDrainHealth) Settle(enabled bool) {
	h.StopsAt = nil
	switch {
	case !enabled && h.StoppedAt != nil:
		h.State = LogDrainStopped
	case !enabled:
		h.State = LogDrainDisabled
		h.FailingSince = nil
	case h.FailingSince != nil:
		h.State = LogDrainFailing
		stops := h.FailingSince.Add(LogDrainStopAfter)
		h.StopsAt = &stops
	default:
		h.State = LogDrainActive
	}
}

// LogDrainVerdict is what a send says about the endpoint.
type LogDrainVerdict string

const (
	// LogDrainNoVerdict is for a batch that was not sent, or whose send Strait cut off.
	LogDrainNoVerdict LogDrainVerdict = ""
	// LogDrainAccepted ends the time of failing.
	LogDrainAccepted LogDrainVerdict = "accepted"
	// LogDrainRefusedContent is an answer about the events, so it neither starts nor ends the time of failing.
	LogDrainRefusedContent LogDrainVerdict = "refused_content"
	// LogDrainFailed starts the time of failing, or goes on with it.
	LogDrainFailed LogDrainVerdict = "failed"
)

// LogDrainAnswer is a verdict and the error the project may read.
type LogDrainAnswer struct {
	Verdict LogDrainVerdict
	Error   string
}

// LogDrainStop turns off a drain that failed for too long. Its batch stays.
type LogDrainStop struct {
	UpTo       int64
	Failures   int
	StatusCode int
	Error      string
}
