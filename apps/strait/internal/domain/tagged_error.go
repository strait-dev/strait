package domain

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// ErrorKind is the coarse class of a domain error. A transport maps kinds to
// its own status codes; domain errors carry no status of their own.
type ErrorKind string

// The error kinds.
const (
	ErrorKindInvalid  ErrorKind = "invalid"
	ErrorKindNotFound ErrorKind = "not_found"
	ErrorKindConflict ErrorKind = "conflict"
	ErrorKindTooLarge ErrorKind = "too_large"
)

// TaggedError is a typed error with a stable name that survives a JSON round
// trip. Every tag is unique in the module, and every field is safe to show to a
// client: errors never carry the input that caused them.
type TaggedError interface {
	error
	json.Marshaler
	ErrorTag() string
	ErrorKind() ErrorKind
}

var (
	_ TaggedError = (*InvalidIDError)(nil)
	_ TaggedError = (*UnknownValueError)(nil)
	_ TaggedError = (*InvalidTransitionError)(nil)
	_ TaggedError = (*InvalidFailureReasonError)(nil)
	_ TaggedError = (*HeldActionRunStateError)(nil)
	_ TaggedError = (*RunDefinitionError)(nil)
	_ TaggedError = (*InvalidTagError)(nil)
	_ TaggedError = (*PayloadTooLargeError)(nil)
	_ TaggedError = (*InvalidAmountError)(nil)
	_ TaggedError = (*InvalidMetadataError)(nil)
	_ TaggedError = (*RunNotFoundError)(nil)
	_ TaggedError = (*UndecodableError)(nil)
	_ TaggedError = (*TriggerWindowError)(nil)
	_ TaggedError = (*WorkflowFieldError)(nil)
	_ TaggedError = (*StepGraphError)(nil)
)

// taggedErrors lists one constructor per tagged error, for DecodeError.
var taggedErrors = []func() TaggedError{
	func() TaggedError { return &InvalidIDError{} },
	func() TaggedError { return &UnknownValueError{} },
	func() TaggedError { return &InvalidTransitionError{} },
	func() TaggedError { return &InvalidFailureReasonError{} },
	func() TaggedError { return &HeldActionRunStateError{} },
	func() TaggedError { return &RunDefinitionError{} },
	func() TaggedError { return &InvalidTagError{} },
	func() TaggedError { return &PayloadTooLargeError{} },
	func() TaggedError { return &InvalidAmountError{} },
	func() TaggedError { return &InvalidMetadataError{} },
	func() TaggedError { return &RunNotFoundError{} },
	func() TaggedError { return &UndecodableError{} },
	func() TaggedError { return &TriggerWindowError{} },
	func() TaggedError { return &WorkflowFieldError{} },
	func() TaggedError { return &StepGraphError{} },
}

const errorTagField = "_tag"

// DecodeError rebuilds a tagged error from its JSON form. An unknown tag or a
// missing field returns a nil TaggedError and an *UndecodableError, which does
// not repeat the input.
func DecodeError(data []byte) (TaggedError, error) {
	var head struct {
		Tag string `json:"_tag"` //nolint:tagliatelle // The _tag key is the wire contract of tagged errors.
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return nil, &UndecodableError{Problem: UndecodableMalformed}
	}
	for _, newError := range taggedErrors {
		decoded := newError()
		if decoded.ErrorTag() != head.Tag {
			continue
		}
		if err := json.Unmarshal(data, decoded); err != nil {
			return nil, err
		}
		return decoded, nil
	}
	return nil, &UndecodableError{Problem: UndecodableUnknownTag}
}

func marshalTaggedError(tag string, fields any) ([]byte, error) {
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("encode %s error: %w", tag, err)
	}
	object := map[string]json.RawMessage{}
	if err := json.Unmarshal(body, &object); err != nil {
		return nil, fmt.Errorf("encode %s error: %w", tag, err)
	}
	quoted, err := json.Marshal(tag)
	if err != nil {
		return nil, fmt.Errorf("encode %s error: %w", tag, err)
	}
	object[errorTagField] = quoted
	return json.Marshal(object)
}

func unmarshalTaggedError(data []byte, tag string, fields any, required ...string) error {
	object := map[string]json.RawMessage{}
	if err := json.Unmarshal(data, &object); err != nil {
		return &UndecodableError{Problem: UndecodableMalformed}
	}
	var got string
	if err := json.Unmarshal(object[errorTagField], &got); err != nil || got != tag {
		return &UndecodableError{Problem: UndecodableUnknownTag}
	}
	for _, name := range required {
		if value, ok := object[name]; !ok || string(value) == jsonNull {
			return &UndecodableError{Problem: UndecodableMissingField}
		}
	}
	if err := json.Unmarshal(data, fields); err != nil {
		return &UndecodableError{Problem: UndecodableMalformed}
	}
	return nil
}

// InvalidIDError reports a public id that cannot be read.
type InvalidIDError struct {
	Reason   IDErrorReason `json:"reason"`
	Expected IDPrefix      `json:"expected,omitempty"`
}

func (e *InvalidIDError) Error() string {
	if e.Expected == "" {
		return fmt.Sprintf("invalid id: %s", e.Reason)
	}
	return fmt.Sprintf("invalid id: %s (expected a %s_ id)", e.Reason, e.Expected)
}

// ErrorTag implements TaggedError.
func (e *InvalidIDError) ErrorTag() string { return "InvalidId" }

// ErrorKind reports a wrong prefix as not found, so an id of another kind gets
// the same answer as an id that does not exist.
func (e *InvalidIDError) ErrorKind() ErrorKind {
	if e.Reason == IDWrongPrefix {
		return ErrorKindNotFound
	}
	return ErrorKindInvalid
}

// MarshalJSON implements json.Marshaler.
func (e *InvalidIDError) MarshalJSON() ([]byte, error) {
	type fields InvalidIDError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *InvalidIDError) UnmarshalJSON(data []byte) error {
	type fields InvalidIDError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "reason")
}

// UnknownValueError reports a string outside a closed set, such as a run state.
// It names the set and not the string, which may be anything a caller sent.
type UnknownValueError struct {
	Subject string `json:"subject"`
}

func (e *UnknownValueError) Error() string { return "unknown " + e.Subject + " value" }

// ErrorTag implements TaggedError.
func (e *UnknownValueError) ErrorTag() string { return "UnknownValue" }

// ErrorKind implements TaggedError.
func (e *UnknownValueError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *UnknownValueError) MarshalJSON() ([]byte, error) {
	type fields UnknownValueError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *UnknownValueError) UnmarshalJSON(data []byte) error {
	type fields UnknownValueError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "subject")
}

// InvalidTransitionError reports a move that is not on the move table of a run,
// a step, or an action.
type InvalidTransitionError struct {
	Subject string `json:"subject"`
	From    string `json:"from"`
	To      string `json:"to"`
}

func (e *InvalidTransitionError) Error() string {
	return fmt.Sprintf("invalid transition: %s -> %s", e.From, e.To)
}

// ErrorTag implements TaggedError.
func (e *InvalidTransitionError) ErrorTag() string { return "InvalidTransition" }

// ErrorKind implements TaggedError.
func (e *InvalidTransitionError) ErrorKind() ErrorKind { return ErrorKindConflict }

// MarshalJSON implements json.Marshaler.
func (e *InvalidTransitionError) MarshalJSON() ([]byte, error) {
	type fields InvalidTransitionError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *InvalidTransitionError) UnmarshalJSON(data []byte) error {
	type fields InvalidTransitionError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "subject", "from", "to")
}

// FailureReasonProblem says how a state and a failure reason disagree.
type FailureReasonProblem string

// The problems.
const (
	FailureReasonRequired   FailureReasonProblem = "required"
	FailureReasonForbidden  FailureReasonProblem = "forbidden"
	FailureReasonNotAllowed FailureReasonProblem = "not_allowed"
)

// InvalidFailureReasonError reports a state and failure reason that cannot go
// together.
type InvalidFailureReasonError struct {
	Subject string               `json:"subject"`
	State   string               `json:"state"`
	Reason  FailureReason        `json:"reason,omitempty"`
	Problem FailureReasonProblem `json:"problem"`
}

func (e *InvalidFailureReasonError) Error() string {
	return fmt.Sprintf("invalid failure reason for a %s in state %s: %s", e.Subject, e.State, e.Problem)
}

// ErrorTag implements TaggedError.
func (e *InvalidFailureReasonError) ErrorTag() string { return "InvalidFailureReason" }

// ErrorKind implements TaggedError.
func (e *InvalidFailureReasonError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *InvalidFailureReasonError) MarshalJSON() ([]byte, error) {
	type fields InvalidFailureReasonError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *InvalidFailureReasonError) UnmarshalJSON(data []byte) error {
	type fields InvalidFailureReasonError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "subject", "state", "problem")
}

// HeldActionRunStateError reports a held action whose run is not waiting.
type HeldActionRunStateError struct {
	RunState RunStateName `json:"run_state"`
}

func (e *HeldActionRunStateError) Error() string {
	return fmt.Sprintf("an action is held, so its run must be waiting, not %s", e.RunState)
}

// ErrorTag implements TaggedError.
func (e *HeldActionRunStateError) ErrorTag() string { return "HeldActionRunNotWaiting" }

// ErrorKind implements TaggedError.
func (e *HeldActionRunStateError) ErrorKind() ErrorKind { return ErrorKindConflict }

// MarshalJSON implements json.Marshaler.
func (e *HeldActionRunStateError) MarshalJSON() ([]byte, error) {
	type fields HeldActionRunStateError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *HeldActionRunStateError) UnmarshalJSON(data []byte) error {
	type fields HeldActionRunStateError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "run_state")
}

// RunDefinitionError reports a run kind paired with the wrong definition.
type RunDefinitionError struct {
	Kind    RunKind `json:"kind"`
	Missing bool    `json:"missing"`
}

func (e *RunDefinitionError) Error() string {
	if e.Missing {
		return fmt.Sprintf("a run of kind %s needs a definition", e.Kind)
	}
	return fmt.Sprintf("a run of kind %s has no definition", e.Kind)
}

// ErrorTag implements TaggedError.
func (e *RunDefinitionError) ErrorTag() string { return "InvalidRunDefinition" }

// ErrorKind implements TaggedError.
func (e *RunDefinitionError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *RunDefinitionError) MarshalJSON() ([]byte, error) {
	type fields RunDefinitionError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *RunDefinitionError) UnmarshalJSON(data []byte) error {
	type fields RunDefinitionError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "kind", "missing")
}

// TagProblem says which tag rule failed.
type TagProblem string

// The problems.
const (
	TagNoSeparator   TagProblem = "no_separator"
	TagEmptyKey      TagProblem = "empty_key"
	TagKeyTooLong    TagProblem = "key_too_long"
	TagValueTooLong  TagProblem = "value_too_long"
	TagBadEncoding   TagProblem = "bad_encoding"
	TagTooMany       TagProblem = "too_many"
	tagNoSingleIndex            = -1
)

// InvalidTagError reports a tag that breaks a rule. Index is the position in
// the list, or -1 when the error is not about one tag of a list.
type InvalidTagError struct {
	Problem TagProblem `json:"problem"`
	Index   int        `json:"index"`
}

func (e *InvalidTagError) Error() string {
	if e.Index == tagNoSingleIndex {
		return fmt.Sprintf("invalid tags: %s", e.Problem)
	}
	return fmt.Sprintf("invalid tag at position %d: %s", e.Index, e.Problem)
}

// ErrorTag implements TaggedError.
func (e *InvalidTagError) ErrorTag() string { return "InvalidTag" }

// ErrorKind implements TaggedError.
func (e *InvalidTagError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *InvalidTagError) MarshalJSON() ([]byte, error) {
	type fields InvalidTagError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *InvalidTagError) UnmarshalJSON(data []byte) error {
	type fields InvalidTagError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "problem", "index")
}

// PayloadTooLargeError reports a value above a size limit. It carries sizes
// only, never the value.
type PayloadTooLargeError struct {
	Size  int64 `json:"size"`
	Limit int64 `json:"limit"`
}

func (e *PayloadTooLargeError) Error() string {
	return fmt.Sprintf("payload too large: %d bytes, limit %d", e.Size, e.Limit)
}

// ErrorTag implements TaggedError.
func (e *PayloadTooLargeError) ErrorTag() string { return "PayloadTooLarge" }

// ErrorKind implements TaggedError.
func (e *PayloadTooLargeError) ErrorKind() ErrorKind { return ErrorKindTooLarge }

// MarshalJSON implements json.Marshaler.
func (e *PayloadTooLargeError) MarshalJSON() ([]byte, error) {
	type fields PayloadTooLargeError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *PayloadTooLargeError) UnmarshalJSON(data []byte) error {
	type fields PayloadTooLargeError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "size", "limit")
}

// AmountProblem says why a number is not an amount of money.
type AmountProblem string

// The problems.
const (
	AmountNotWhole AmountProblem = "not_a_whole_number"
	AmountNegative AmountProblem = "negative"
	AmountTooLarge AmountProblem = "above_safe_integer"
)

// InvalidAmountError reports a number that is not a valid micro-dollar amount.
type InvalidAmountError struct {
	Problem AmountProblem `json:"problem"`
}

func (e *InvalidAmountError) Error() string {
	return fmt.Sprintf("invalid micro-dollar amount: %s", e.Problem)
}

// ErrorTag implements TaggedError.
func (e *InvalidAmountError) ErrorTag() string { return "InvalidAmount" }

// ErrorKind implements TaggedError.
func (e *InvalidAmountError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *InvalidAmountError) MarshalJSON() ([]byte, error) {
	type fields InvalidAmountError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *InvalidAmountError) UnmarshalJSON(data []byte) error {
	type fields InvalidAmountError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "problem")
}

// MetadataProblem says which run metadata rule failed.
type MetadataProblem string

// The problems.
const (
	MetadataNotObject   MetadataProblem = "not_an_object"
	MetadataTooLarge    MetadataProblem = "too_large"
	MetadataTooDeep     MetadataProblem = "too_deep"
	MetadataReservedKey MetadataProblem = "reserved_key"
)

// InvalidMetadataError reports run metadata that breaks a rule. It does not
// repeat keys or values.
type InvalidMetadataError struct {
	Problem MetadataProblem `json:"problem"`
}

func (e *InvalidMetadataError) Error() string {
	return fmt.Sprintf("invalid run metadata: %s", e.Problem)
}

// ErrorTag implements TaggedError.
func (e *InvalidMetadataError) ErrorTag() string { return "InvalidMetadata" }

// ErrorKind implements TaggedError.
func (e *InvalidMetadataError) ErrorKind() ErrorKind {
	if e.Problem == MetadataTooLarge {
		return ErrorKindTooLarge
	}
	return ErrorKindInvalid
}

// MarshalJSON implements json.Marshaler.
func (e *InvalidMetadataError) MarshalJSON() ([]byte, error) {
	type fields InvalidMetadataError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *InvalidMetadataError) UnmarshalJSON(data []byte) error {
	type fields InvalidMetadataError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "problem")
}

// RunNotFoundError reports a run the caller cannot see. A run that does not
// exist and a run of another project are the same value, so the error never
// tells whether an id exists.
type RunNotFoundError struct {
	RunID string `json:"run_id"`
}

// NewRunNotFoundError builds the error from the id a caller sent. Only a well
// formed run id is kept; anything else becomes a short label that names the
// failed check.
func NewRunNotFoundError(input string) *RunNotFoundError {
	if _, err := ParseID(IDPrefixRun, input); err != nil {
		return &RunNotFoundError{RunID: invalidIDLabel(err)}
	}
	return &RunNotFoundError{RunID: input}
}

// NewRunNotFoundErrorForID builds the error from a stored run id.
func NewRunNotFoundErrorForID(id uuid.UUID) *RunNotFoundError {
	encoded, err := EncodeID(IDPrefixRun, id)
	if err != nil {
		return &RunNotFoundError{RunID: invalidIDLabel(err)}
	}
	return &RunNotFoundError{RunID: encoded}
}

func invalidIDLabel(err error) string {
	var invalid *InvalidIDError
	if !errors.As(err, &invalid) {
		return "invalid"
	}
	return "invalid:" + string(invalid.Reason)
}

func (e *RunNotFoundError) Error() string { return "run not found: " + e.RunID }

// ErrorTag implements TaggedError.
func (e *RunNotFoundError) ErrorTag() string { return "RunNotFound" }

// ErrorKind implements TaggedError.
func (e *RunNotFoundError) ErrorKind() ErrorKind { return ErrorKindNotFound }

// MarshalJSON implements json.Marshaler.
func (e *RunNotFoundError) MarshalJSON() ([]byte, error) {
	type fields RunNotFoundError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *RunNotFoundError) UnmarshalJSON(data []byte) error {
	type fields RunNotFoundError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "run_id")
}

// UndecodableProblem says why an error body could not be read.
type UndecodableProblem string

// The problems.
const (
	UndecodableMalformed    UndecodableProblem = "malformed"
	UndecodableUnknownTag   UndecodableProblem = "unknown_tag"
	UndecodableMissingField UndecodableProblem = "missing_field"
)

// UndecodableError reports an error body that is not a known tagged error.
type UndecodableError struct {
	Problem UndecodableProblem `json:"problem"`
}

func (e *UndecodableError) Error() string {
	return fmt.Sprintf("undecodable error body: %s", e.Problem)
}

// ErrorTag implements TaggedError.
func (e *UndecodableError) ErrorTag() string { return "UndecodableError" }

// ErrorKind implements TaggedError.
func (e *UndecodableError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *UndecodableError) MarshalJSON() ([]byte, error) {
	type fields UndecodableError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *UndecodableError) UnmarshalJSON(data []byte) error {
	type fields UndecodableError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "problem")
}
