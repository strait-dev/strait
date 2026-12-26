// Package publicid gives ids their public form at the moment they leave Strait. The database, the idempotency hashes
// and the Record keep the UUID (ADR 0004), so whoever writes a payload writes UUIDs, and whoever sends it calls this
// package last.
package publicid

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/google/uuid"

	"strait/internal/domain"
)

// uuidTextLength is the length of a UUID in its canonical form, the only one that is read as an id.
const uuidTextLength = 36

// Encode returns id with its prefix. An id that has no public form is returned as it is: one that is public already,
// the text id of another system, and a UUID of another version than 7.
func Encode(prefix domain.IDPrefix, id string) string {
	if len(id) != uuidTextLength {
		return id
	}
	parsed, err := uuid.Parse(id)
	if err != nil {
		return id
	}
	public, err := domain.EncodeID(prefix, parsed)
	if err != nil {
		return id
	}
	return public
}

// UUID returns the UUID of a public id of any kind, and any other text as it is. It is for the fake receivers of the
// tests, which compare what they were sent with what the database holds. A request is read with domain.ParseID, which
// also checks the kind.
func UUID(id string) string {
	_, parsed, err := domain.DecodeID(id)
	if err != nil {
		return id
	}
	return parsed.String()
}

// approverPrefixes is what the id after the start of an approver names. An approver without one of these is a person or
// the subject of a token, whose text is not an id of Strait.
var approverPrefixes = map[string]domain.IDPrefix{"apikey:": domain.IDPrefixAPIKey, "role:": domain.IDPrefixRole}

// Approver returns an entry of a list of approvers with the id it names in its public form.
func Approver(entry string) string {
	for start, prefix := range approverPrefixes {
		if id, ok := strings.CutPrefix(entry, start); ok {
			return start + Encode(prefix, id)
		}
	}
	return entry
}

// StoredApprover is Approver backwards. An entry whose id is of another kind, or is no id, is returned as it is, and
// approvals.CheckApprovers refuses it.
func StoredApprover(entry string) string {
	for start, prefix := range approverPrefixes {
		id, ok := strings.CutPrefix(entry, start)
		if !ok {
			continue
		}
		if parsed, err := domain.ParseID(prefix, id); err == nil {
			return start + parsed.String()
		}
	}
	return entry
}

// Target returns the id of what a run of kind is a run of. A kind that is not known is a job's: the events of job runs
// are the ones that do not name it.
func Target(kind domain.RunKind, id string) string { return Encode(targetPrefix(kind), id) }

func targetPrefix(kind domain.RunKind) domain.IDPrefix {
	switch kind {
	case domain.RunKindWorkflow:
		return domain.IDPrefixWorkflow
	case domain.RunKindPipeline:
		return domain.IDPrefixPipeline
	default:
		return domain.IDPrefixJob
	}
}

func versionPrefix(kind domain.RunKind) domain.IDPrefix {
	switch kind {
	case domain.RunKindWorkflow:
		return domain.IDPrefixWorkflowVersion
	case domain.RunKindPipeline:
		return domain.IDPrefixPipelineVersion
	default:
		return domain.IDPrefixJobVersion
	}
}

// fieldPrefixes names the fields of a message that hold an id of one kind of thing. org_id is not one of them: an
// organization keeps the id of the sign-in service, which is sent as it is.
var fieldPrefixes = map[string]domain.IDPrefix{
	"action_id":        domain.IDPrefixAction,
	"approval_id":      domain.IDPrefixApproval,
	"delivery_id":      domain.IDPrefixWebhookDelivery,
	"environment_id":   domain.IDPrefixEnvironment,
	"event_id":         domain.IDPrefixOutboxEvent,
	"event_trigger_id": domain.IDPrefixRunWait,
	"parent_run_id":    domain.IDPrefixRun,
	"pipeline_id":      domain.IDPrefixPipeline,
	"pipeline_run_id":  domain.IDPrefixRun,
	"project_id":       domain.IDPrefixProject,
	"run_id":           domain.IDPrefixRun,
	"schedule_id":      domain.IDPrefixSchedule,
	"slo_id":           domain.IDPrefixSLO,
	"step_run_id":      domain.IDPrefixPipelineStepRun,
	"subscription_id":  domain.IDPrefixWebhookSubscription,
	"trigger_id":       domain.IDPrefixRunWait,
	"wait_id":          domain.IDPrefixRunWait,
	"workflow_id":      domain.IDPrefixWorkflow,
}

// Object returns a message with the ids of its own fields in their public form. Only the fields Strait names are read,
// and the object in "target": a result, an input or any other value of the customer is sent byte for byte. The order
// of the keys and the space between them stay, so the same message always has the same bytes. Bytes that are no JSON
// object are returned as they are.
func Object(message []byte) []byte {
	return rewrite(message, func(all []field) func(field) []byte {
		kind := kindOf(all)
		return func(f field) []byte {
			if f.name == "target" {
				return target(f.value)
			}
			if prefix, ok := fieldPrefix(f.name, kind); ok {
				return encodeValue(prefix, f.value)
			}
			return f.value
		}
	})
}

// target returns the object that names what a run is a run of, with public ids.
func target(message []byte) []byte {
	return rewrite(message, func(all []field) func(field) []byte {
		kind := kindOf(all)
		return func(f field) []byte {
			switch f.name {
			case "id":
				return encodeValue(targetPrefix(kind), f.value)
			case "version_id":
				return encodeValue(versionPrefix(kind), f.value)
			default:
				return f.value
			}
		}
	})
}

func fieldPrefix(name string, kind domain.RunKind) (domain.IDPrefix, bool) {
	switch name {
	case "job_id":
		// The event of a run of any kind names its definition here.
		return targetPrefix(kind), true
	case "version_id":
		return versionPrefix(kind), true
	default:
		prefix, ok := fieldPrefixes[name]
		return prefix, ok
	}
}

// kindOf is the kind of run the fields are about. A message that does not say it and names a workflow is about one.
func kindOf(fields []field) domain.RunKind {
	var kind domain.RunKind
	for _, f := range fields {
		switch f.name {
		case "kind":
			var named string
			if json.Unmarshal(f.value, &named) == nil && named != "" {
				return domain.RunKind(named)
			}
		case "workflow_id":
			kind = domain.RunKindWorkflow
		}
	}
	return kind
}

// field is one member of an object: its value is message[start:start+len(value)].
type field struct {
	name  string
	value []byte
	start int
}

// rewrite replaces values of the object's own fields and copies everything else.
func rewrite(message []byte, choose func([]field) func(field) []byte) []byte {
	fields, ok := readFields(message)
	if !ok {
		return message
	}
	replace := choose(fields)
	var (
		out    []byte
		copied int
	)
	for _, f := range fields {
		value := replace(f)
		if bytes.Equal(value, f.value) {
			continue
		}
		if out == nil {
			out = make([]byte, 0, len(message))
		}
		out = append(out, message[copied:f.start]...)
		out = append(out, value...)
		copied = f.start + len(f.value)
	}
	if out == nil {
		return message
	}
	return append(out, message[copied:]...) //nolint:nilaway // A message with a field to replace is not empty.
}

// readFields returns the members of an object in their order, and false for anything else.
func readFields(message []byte) ([]field, bool) {
	decoder := json.NewDecoder(bytes.NewReader(message))
	if open, err := decoder.Token(); err != nil || open != json.Delim('{') {
		return nil, false
	}
	fields := make([]field, 0, 16)
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return nil, false
		}
		name, ok := key.(string)
		if !ok {
			return nil, false
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, false
		}
		start := int(decoder.InputOffset()) - len(value)
		fields = append(fields, field{name: name, value: message[start : start+len(value)], start: start})
	}
	if _, err := decoder.Token(); err != nil {
		return nil, false
	}
	return fields, true
}

// encodeValue returns the JSON text of an id with its prefix, and any other value as it is.
func encodeValue(prefix domain.IDPrefix, value []byte) []byte {
	if len(value) != uuidTextLength+len(`""`) || value[0] != '"' {
		return value
	}
	id := string(value[1 : len(value)-1])
	public := Encode(prefix, id)
	if public == id {
		return value
	}
	return []byte(`"` + public + `"`)
}
