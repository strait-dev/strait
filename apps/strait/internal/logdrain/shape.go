package logdrain

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"strait/internal/domain"
)

const (
	vendorSource = "strait"
	// splunkSourceType names the shape of a line for Splunk's field extraction.
	splunkSourceType = "strait:run_event"

	// A run over the batch bound is sent whole, and the vendors refuse a request over theirs. Datadog takes
	// 1,000 entries and 5 MB; the bytes stay under it.
	datadogPartEntries = 1000
	datadogPartBytes   = 4_500_000
	// splunkPartBytes is the limit Splunk Cloud advises for its collector. Splunk Enterprise takes more.
	splunkPartBytes = 1_000_000

	// datadogOldestTimestamp is under the 18 hours after which Datadog answers 202 and then drops a log.
	datadogOldestTimestamp = 17 * time.Hour
)

// drainPart is the body of one request and the events in it.
type drainPart struct {
	payload []byte
	events  []domain.RunEvent
}

// drainParts writes a batch in the shape of the drain's type. A vendor's batch is cut into the requests the
// vendor takes. A type that is not known has the generic shape.
func drainParts(drainType string, batch []domain.LogDrainEvent, now time.Time) ([]drainPart, error) {
	switch drainType {
	case domain.LogDrainTypeDatadog:
		return packParts(batch, partLimits{entries: datadogPartEntries, bytes: datadogPartBytes}, jsonArray,
			func(line drainLine) any { return newDatadogLog(line, now) })
	case domain.LogDrainTypeSplunk:
		return packParts(batch, partLimits{bytes: splunkPartBytes}, jsonLines,
			func(line drainLine) any { return newSplunkEvent(line) })
	}
	lines := make([]drainLine, len(batch))
	events := make([]domain.RunEvent, len(batch))
	for i := range batch {
		lines[i], events[i] = newDrainLine(&batch[i]), batch[i].Event
	}
	payload, err := jsonMarshal(lines)
	if err != nil {
		return nil, fmt.Errorf("marshal events: %w", err)
	}
	return []drainPart{{payload: payload, events: events}}, nil
}

// framing says what goes around and between the entries of a request.
type framing struct{ open, separator, end string }

var (
	jsonArray = framing{open: "[", separator: ",", end: "]"}
	jsonLines = framing{separator: "\n"}
)

type partLimits struct {
	entries int // 0 is no limit
	bytes   int
}

// packParts fills requests in order, so a batch sent again is cut at the same places. An entry over the limit
// goes alone.
func packParts(batch []domain.LogDrainEvent, limits partLimits, frame framing, entry func(drainLine) any) ([]drainPart, error) {
	var (
		parts []drainPart
		part  drainPart
	)
	finish := func() {
		part.payload = append(part.payload, frame.end...)
		parts = append(parts, part)
		part = drainPart{}
	}
	for i := range batch {
		encoded, err := jsonMarshal(entry(newDrainLine(&batch[i])))
		if err != nil {
			return nil, fmt.Errorf("marshal events: %w", err)
		}
		size := len(part.payload) + len(frame.separator) + len(encoded) + len(frame.end)
		if n := len(part.events); n > 0 && (size > limits.bytes || n == limits.entries) {
			finish()
		}
		if len(part.events) == 0 {
			part.payload = append(part.payload, frame.open...)
		} else {
			part.payload = append(part.payload, frame.separator...)
		}
		part.payload = append(part.payload, encoded...)
		part.events = append(part.events, batch[i].Event)
	}
	if len(part.events) > 0 {
		finish()
	}
	return parts, nil
}

// datadogLog is one entry of Datadog's v2 logs intake. The first fields are the ones Datadog reads; the rest
// become attributes of the log.
type datadogLog struct {
	Source  string `json:"ddsource"`
	Service string `json:"service"`
	Status  string `json:"status"`
	Message string `json:"message"`
	// Timestamp is left out for an old line, which Datadog would drop: it then uses the time of arrival, and
	// created_at still says when the line was written.
	Timestamp string `json:"timestamp,omitempty"`

	ID        string          `json:"id"`
	RunID     string          `json:"run_id"`
	Type      string          `json:"type"`
	Data      json.RawMessage `json:"data,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	EventID   string          `json:"event_id,omitempty"`
	Seq       int64           `json:"seq,omitempty"`
	Version   int             `json:"version,omitempty"`
}

func newDatadogLog(line drainLine, now time.Time) datadogLog {
	log := datadogLog{
		Source: vendorSource, Service: vendorSource, Status: line.Level, Message: line.Message,
		ID: line.ID, RunID: line.RunID, Type: string(line.Type), Data: line.Data, CreatedAt: line.CreatedAt,
		EventID: line.EventID, Seq: line.Seq, Version: line.Version,
	}
	if log.Status == "" {
		log.Status = "info"
	}
	if log.Message == "" {
		// Datadog requires a message.
		log.Message = log.Type
	}
	if now.Sub(line.CreatedAt) < datadogOldestTimestamp {
		log.Timestamp = line.CreatedAt.UTC().Format(time.RFC3339Nano)
	}
	return log
}

// splunkEvent is the envelope of Splunk's HTTP Event Collector. A request holds them one after the other.
type splunkEvent struct {
	// Time is in seconds. Without it Splunk uses the time of arrival.
	Time       json.Number `json:"time,omitempty"`
	Source     string      `json:"source"`
	SourceType string      `json:"sourcetype"`
	Event      drainLine   `json:"event"`
}

func newSplunkEvent(line drainLine) splunkEvent {
	event := splunkEvent{Source: vendorSource, SourceType: splunkSourceType, Event: line}
	if !line.CreatedAt.IsZero() {
		event.Time = json.Number(fmt.Sprintf("%d.%06d", line.CreatedAt.Unix(), line.CreatedAt.Nanosecond()/1000))
	}
	return event
}

const (
	datadogKeyHeader    = "Dd-Api-Key"
	splunkChannelHeader = "X-Splunk-Request-Channel"
)

// setVendorHeaders adds what the drain's type asks for beside its auth config.
func setVendorHeaders(header http.Header, drain *domain.LogDrain) {
	token := ""
	if drain.AuthType == domain.LogDrainAuthToken {
		token = strings.TrimSpace(drain.AuthConfig["token"])
	}
	switch drain.DrainType {
	case domain.LogDrainTypeDatadog:
		if token != "" {
			header.Set(datadogKeyHeader, token)
		}
	case domain.LogDrainTypeSplunk:
		if token != "" {
			header.Set("Authorization", "Splunk "+token)
		}
		// A collector that acknowledges indexing answers 400 to a request without a channel, which would give up
		// on every run. The acknowledgment itself is not read.
		if header.Get(splunkChannelHeader) == "" {
			header.Set(splunkChannelHeader, drain.ID)
		}
	}
}
