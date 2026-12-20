package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// askedKey is the field of a created event that says who asked for the run.
const askedKey = "asked"

// Asked is who asked for a run, and how. A trigger saves it in the created event of the run, in the statement that
// creates the run, and the relay writes the trigger's entry in the Record from it: one entry when the trigger
// commits and none when it does not. A run nobody asked for, such as one of a schedule, has none. A trigger that waits in
// a debounce window or a batch saves it in an event of its own (store.TopicTriggerBuffered).
type Asked struct {
	// Action is the action of the entry: job.triggered, job.bulk_triggered, pipeline.triggered or workflow.triggered.
	Action    string `json:"action"`
	ActorID   string `json:"actor_id,omitempty"`
	ActorType string `json:"actor_type,omitempty"`
	RemoteIP  string `json:"remote_ip,omitempty"`
	UserAgent string `json:"user_agent,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
	// AuthKind is how the request was authenticated, such as api_key, oidc, session or domain.AuditInternalSecret.
	AuthKind string `json:"auth_kind,omitempty"`
	// Details are what the route adds to the entry, such as the priority or the batch of a bulk trigger. The caller
	// redacts them. The facts of the run are added by the relay, which wins over a detail of the same name.
	Details map[string]any `json:"details,omitempty"`
}

// askedOf is what the entry of each action is about, and the kind of run it creates.
var askedOf = map[string]domain.RunKind{
	domain.AuditActionJobTriggered:      domain.RunKindJob,
	domain.AuditActionJobBulkTriggered:  domain.RunKindJob,
	domain.AuditActionPipelineTriggered: domain.RunKindPipeline,
	domain.AuditActionWorkflowTriggered: domain.RunKindWorkflow,
}

// maxAskedBytes leaves room in an event for its other fields. A trigger is not refused for what only its entry says.
const maxAskedBytes = 16 << 10

var errAskedAction = errors.New("the action is not one of a trigger")

// Encode returns the value a trigger hands the store with its run. Details over the size an event has room for are
// left out and named so. An error is a mistake of the caller: an action that is none of a trigger, or details that
// cannot be encoded.
func (a *Asked) Encode() (json.RawMessage, error) {
	if _, ok := askedOf[a.Action]; !ok {
		return nil, fmt.Errorf("encode who asked for a run: %w: %q", errAskedAction, a.Action)
	}
	encoded, err := json.Marshal(a)
	if err != nil {
		return nil, fmt.Errorf("encode who asked for a run: %w", err)
	}
	if len(encoded) > maxAskedBytes {
		short := *a
		short.Details = map[string]any{"details_left_out": true}
		if encoded, err = json.Marshal(short); err != nil {
			return nil, fmt.Errorf("encode who asked for a run: %w", err)
		}
	}
	// jsonb takes no NUL, and an odd header must not fail the trigger.
	return withoutNUL(encoded), nil
}

// withoutNUL drops each escaped NUL of a JSON document. An escaped backslash before u0000 is text, not a NUL.
func withoutNUL(document []byte) []byte {
	const nul = `\u0000`
	if !bytes.Contains(document, []byte(nul)) {
		return document
	}
	out := make([]byte, 0, len(document))
	for i := 0; i < len(document); i++ {
		if document[i] != '\\' {
			out = append(out, document[i])
			continue
		}
		if bytes.HasPrefix(document[i:], []byte(nul)) {
			i += len(nul) - 1
			continue
		}
		out = append(out, document[i], document[i+1])
		i++
	}
	return out
}

// readAsked reads who asked for a run of one of the kinds. It reports false for a run nobody asked for, and for a value this
// relay cannot read: such a run keeps the entry of a run nobody asked for, so it never goes unrecorded.
func readAsked(raw json.RawMessage, kinds ...domain.RunKind) (Asked, bool) {
	if len(raw) == 0 {
		return Asked{}, false
	}
	var asked Asked
	if err := json.Unmarshal(raw, &asked); err != nil {
		return Asked{}, false
	}
	of, ok := askedOf[asked.Action]
	return asked, ok && slices.Contains(kinds, of)
}

// entry is the trigger's entry in the Record for the run that it created.
func (a *Asked) entry(event store.OutboxEvent, targetID, runID, state string) (*domain.AuditEvent, error) {
	facts := map[string]any{"change": "created", "run_id": runID, "status": state}
	if askedOf[a.Action] == domain.RunKindWorkflow {
		// A trigger whose key returned an earlier run creates none, and leaves no event.
		facts["created"] = true
	}
	return a.entryOf(event, targetID, facts)
}

// entryOf is the trigger's entry in the Record. Its id is the event's, and it commits with the event's publication
// mark, so an event leaves exactly one entry. Project, target and facts are the event's own, never the request's.
func (a *Asked) entryOf(event store.OutboxEvent, targetID string, facts map[string]any) (*domain.AuditEvent, error) {
	kind := askedOf[a.Action]
	details := make(map[string]any, len(a.Details)+len(facts)+6)
	maps.Copy(details, a.Details)
	maps.Copy(details, facts)
	details["changed_at"] = event.CreatedAt.UTC().Format(time.RFC3339Nano)
	details["event_id"] = event.ID
	details["project_id"] = event.ProjectID
	details["schema_version"] = runAuditSchema
	details[string(kind)+"_id"] = targetID
	if a.AuthKind != "" {
		details[domain.AuditDetailAuthenticatedWith] = a.AuthKind
	}
	encoded, err := json.Marshal(details)
	if err != nil {
		return nil, fmt.Errorf("marshal audit details: %w", err)
	}
	return &domain.AuditEvent{
		ID:            event.ID,
		ProjectID:     event.ProjectID,
		ActorID:       a.ActorID,
		ActorType:     a.ActorType,
		Action:        a.Action,
		ResourceType:  string(kind),
		ResourceID:    targetID,
		Details:       encoded,
		RemoteIP:      a.RemoteIP,
		UserAgent:     a.UserAgent,
		RequestID:     a.RequestID,
		TraceID:       a.TraceID,
		SchemaVersion: domain.AuditEventSchemaVersionCurrent,
	}, nil
}

// publicRecord is the payload of an event as a live update sends it: where a thing is in its life is its status, and who
// asked is left out, whose address and user agent only a reader of the Record may see.
func publicRecord(event store.OutboxEvent) (json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(event.Payload, &fields); err != nil {
		return nil, err
	}
	delete(fields, askedKey)
	if event.AggregateType == approvalAggregate {
		// Who may see an approval is decided for each person: the update says which one moved, and no more.
		maps.DeleteFunc(fields, func(name string, _ json.RawMessage) bool { return !approvalUpdateFields[name] })
	}
	for stored, public := range statusFields {
		if value, ok := fields[stored]; ok {
			delete(fields, stored)
			fields[public] = value
		}
	}
	return json.Marshal(fields)
}

const approvalAggregate = "approval"

// approvalUpdateFields are the fields of an approval event that a live update carries, under the names they are stored by.
var approvalUpdateFields = map[string]bool{"approval_id": true, "project_id": true, "run_id": true, "state": true, "expires_at": true}

// statusFields are the fields of an outbox payload that say where a thing is in its life, and their names outside.
var statusFields = map[string]string{"state": "status", "from_state": "from_status", "undo_state": "undo_status"}

// publicTopic is the topic of an event as a live update names it.
func publicTopic(topic string) string {
	if base, ok := strings.CutSuffix(topic, ".state_changed"); ok {
		return base + ".status_changed"
	}
	return topic
}
