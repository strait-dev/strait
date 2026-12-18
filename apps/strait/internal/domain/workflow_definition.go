package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// WorkflowProtocolVersion is the version of the workflow protocol this server speaks.
const WorkflowProtocolVersion = "1.0"

// Bounds of the times a definition names, as the registration schema has them.
const (
	MinWorkflowBudget  = time.Second
	MaxWorkflowBudget  = 24 * time.Hour
	MaxWorkflowURLSize = 2048
)

// codeVersionPattern is the codeVersion of the protocol's definitions.json.
var codeVersionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:+/@-]{0,127}$`)

// ValidCodeVersion reports whether v may name a build of the customer's code.
func ValidCodeVersion(v string) bool { return codeVersionPattern.MatchString(v) }

// WorkflowFieldError is a refused field of a registration or a trigger. Reason never holds the
// value that was sent.
type WorkflowFieldError struct {
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

func (e *WorkflowFieldError) Error() string { return e.Field + ": " + e.Reason }

// ErrorTag implements TaggedError.
func (e *WorkflowFieldError) ErrorTag() string { return "WorkflowFieldInvalid" }

// ErrorKind implements TaggedError.
func (e *WorkflowFieldError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *WorkflowFieldError) MarshalJSON() ([]byte, error) {
	type fields WorkflowFieldError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *WorkflowFieldError) UnmarshalJSON(data []byte) error {
	type fields WorkflowFieldError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "field", "reason")
}

func fieldError(field, format string, args ...any) *WorkflowFieldError {
	return &WorkflowFieldError{Field: field, Reason: fmt.Sprintf(format, args...)}
}

// CheckWorkflowName checks a slug or a name: 1 to 255 characters and no control character. The slug of a new
// workflow also has to pass CheckSlug, which only the store can ask, since an older slug goes on registering.
func CheckWorkflowName(field, name string) error {
	if !utf8.ValidString(name) {
		return fieldError(field, "is not valid UTF-8")
	}
	if n := utf8.RuneCountInString(name); n < 1 || n > MaxWorkflowSlugLength {
		return fieldError(field, "must be 1 to %d characters", MaxWorkflowSlugLength)
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return fieldError(field, "must not hold a control character")
		}
	}
	return nil
}

// WorkflowDefinitionInput is one workflow as a registration sends it, before it is checked.
type WorkflowDefinitionInput struct {
	Slug        string
	Name        string
	Description string
	InputSchema json.RawMessage
	Retry       json.RawMessage
	// BudgetMS, TimeoutMS and RunTimeoutMS are 0 for the default of the server.
	BudgetMS, TimeoutMS, RunTimeoutMS int64
	// VersionGone is the policy the registration sets for the workflow, or empty to keep the one it has. It is
	// a setting of the workflow and not part of the definition, so it changes no hash.
	VersionGone VersionGonePolicy
}

// workflowRetry is the retry policy of a workflow: the policy of a job and the number of tries.
type workflowRetry struct {
	RetryPolicy

	MaxAttempts *int `json:"max_attempts,omitempty"`
}

// NewWorkflowDefinition checks one workflow of a registration and returns its definition. field
// is the place of the workflow in the request, such as workflows[2], for the error.
func NewWorkflowDefinition(field string, in *WorkflowDefinitionInput) (WorkflowDefinition, error) {
	if err := checkWorkflowSettings(field, in); err != nil {
		return WorkflowDefinition{}, err
	}
	def := WorkflowDefinition{Name: in.Name, Description: in.Description, MaxAttempts: DefaultWorkflowAttempts}
	if def.Name == "" {
		def.Name = in.Slug
	}
	if err := CheckWorkflowName(field+".name", def.Name); err != nil {
		return WorkflowDefinition{}, err
	}
	// A worker registers with strings no JSON decoder cleaned, and a text column refuses a NUL.
	if !utf8.ValidString(def.Description) || utf8.RuneCountInString(def.Description) > MaxWorkflowDescriptionLength ||
		strings.ContainsRune(def.Description, 0) {
		return WorkflowDefinition{}, fieldError(field+".description", "must be valid UTF-8 of at most %d characters, without NUL", MaxWorkflowDescriptionLength)
	}
	var err error
	if def.InputSchema, err = workflowInputSchema(field+".input_schema", in.InputSchema); err != nil {
		return WorkflowDefinition{}, err
	}
	if def.Retry, err = compactObject(field+".retry", in.Retry); err != nil {
		return WorkflowDefinition{}, err
	}
	if def.Retry != nil {
		if def.MaxAttempts, err = retryAttempts(field+".retry", def.Retry); err != nil {
			return WorkflowDefinition{}, err
		}
	}
	if err := def.setTimes(field, in); err != nil {
		return WorkflowDefinition{}, err
	}
	return def, nil
}

// checkWorkflowSettings checks the slug and the version gone policy of one workflow, the fields a
// registration carries that are not part of its definition.
func checkWorkflowSettings(field string, in *WorkflowDefinitionInput) error {
	if err := CheckWorkflowName(field+".slug", in.Slug); err != nil {
		return err
	}
	if in.VersionGone != "" && !in.VersionGone.Valid() {
		return fieldError(field+".version_gone_policy", "must be move_on or hold")
	}
	return nil
}

// workflowInputSchema returns the compact input schema of a definition, or nil for none, once it
// compiles.
func workflowInputSchema(field string, raw json.RawMessage) (json.RawMessage, error) {
	schema, err := compactObject(field, raw)
	if err != nil || schema == nil {
		return nil, err
	}
	if _, err := compileWorkflowInputSchema(schema); err != nil {
		return nil, fieldError(field, "is not a JSON Schema this server can use")
	}
	return schema, nil
}

func (d *WorkflowDefinition) setTimes(field string, in *WorkflowDefinitionInput) error {
	var err error
	if d.Budget, err = workflowTime(field+".budget_ms", in.BudgetMS, MaxWorkflowBudget); err != nil {
		return err
	}
	if d.Timeout, err = workflowTime(field+".timeout_ms", in.TimeoutMS, MaxWorkflowCallTimeout); err != nil {
		return err
	}
	d.RunTimeout, err = workflowTime(field+".run_timeout_ms", in.RunTimeoutMS, MaxWorkflowRunTimeout)
	return err
}

// compactObject returns raw without spaces, so two registrations that differ only in layout
// have one definition. Absent and null are no value.
func compactObject(field string, raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	// The column is json, which takes only UTF-8; json.Valid does not check the bytes inside a string.
	if trimmed[0] != '{' || !json.Valid(trimmed) || !utf8.Valid(trimmed) {
		return nil, fieldError(field, "must be a JSON object in UTF-8")
	}
	var out bytes.Buffer
	if err := json.Compact(&out, trimmed); err != nil {
		return nil, fieldError(field, "must be a JSON object")
	}
	return out.Bytes(), nil
}

func retryAttempts(field string, raw json.RawMessage) (int, error) {
	var retry workflowRetry
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&retry); err != nil {
		return 0, fieldError(field, "is not a retry policy")
	}
	if err := retry.Validate(); err != nil {
		return 0, fieldError(field, "%s", err.Error())
	}
	if retry.MaxAttempts == nil {
		return DefaultWorkflowAttempts, nil
	}
	if *retry.MaxAttempts < 1 || *retry.MaxAttempts > MaxWorkflowAttempts {
		return 0, fieldError(field+".max_attempts", "must be 1 to %d", MaxWorkflowAttempts)
	}
	return *retry.MaxAttempts, nil
}

func workflowTime(field string, ms int64, most time.Duration) (time.Duration, error) {
	if ms == 0 {
		return 0, nil
	}
	if ms < MinWorkflowTimeout.Milliseconds() || ms > most.Milliseconds() {
		return 0, fieldError(field, "must be %d to %d", MinWorkflowTimeout.Milliseconds(), most.Milliseconds())
	}
	return time.Duration(ms) * time.Millisecond, nil
}

const definitionHashDomain = "strait.workflow.definition.v1"

// Hash names the definition: the same hash is the same definition. Each part has its length in
// front, as in StepKey, so no two definitions share an input.
func (d *WorkflowDefinition) Hash() [sha256.Size]byte {
	parts := [...]string{
		definitionHashDomain, d.Name, d.Description, string(d.InputSchema), string(d.Retry),
		strconv.Itoa(d.MaxAttempts), strconv.FormatInt(d.Budget.Milliseconds(), 10),
		strconv.FormatInt(d.Timeout.Milliseconds(), 10), strconv.FormatInt(d.RunTimeout.Milliseconds(), 10),
	}
	size := 0
	for _, part := range parts {
		size += 8 + len(part) // The length in front of each part.
	}
	hashed := make([]byte, 0, size)
	for _, part := range parts {
		hashed = binary.BigEndian.AppendUint64(hashed, uint64(len(part)))
		hashed = append(hashed, part...)
	}
	return sha256.Sum256(hashed)
}

// workflowSchemaURL names an input schema while it is compiled. It is never fetched.
const workflowSchemaURL = "strait:workflow-input-schema.json"

// maxWorkflowSchemaDepth bounds how deep an input schema nests, as the JSON depth of the protocol.
const maxWorkflowSchemaDepth = 100

var errWorkflowSchemaReference = errors.New("an input schema may refer only to itself")

// noWorkflowSchemaLoader refuses every reference that leaves a schema: the library's own loader
// opens files, and a registration must not make the server read one or call an address.
type noWorkflowSchemaLoader struct{}

func (noWorkflowSchemaLoader) Load(string) (any, error) { return nil, errWorkflowSchemaReference }

func compileWorkflowInputSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode input schema: %w", err)
	}
	if nestsDeeper(doc, maxWorkflowSchemaDepth) {
		return nil, errors.New("input schema nests too deep")
	}
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(noWorkflowSchemaLoader{})
	if err := compiler.AddResource(workflowSchemaURL, doc); err != nil {
		return nil, fmt.Errorf("add input schema: %w", err)
	}
	schema, err := compiler.Compile(workflowSchemaURL)
	if err != nil {
		return nil, fmt.Errorf("compile input schema: %w", err)
	}
	return schema, nil
}

// nestsDeeper stops one level past the limit, so the input does not decide how deep it recurses.
func nestsDeeper(value any, levels int) bool {
	if levels < 0 {
		return true
	}
	switch value := value.(type) {
	case map[string]any:
		for _, child := range value {
			if nestsDeeper(child, levels-1) {
				return true
			}
		}
	case []any:
		for _, child := range value {
			if nestsDeeper(child, levels-1) {
				return true
			}
		}
	}
	return false
}

// ErrWorkflowInputInvalid means the input of a trigger does not match the input schema of the
// version its run is pinned to.
var ErrWorkflowInputInvalid = errors.New("the input does not match the input schema of the workflow")

// CheckWorkflowInput checks input against an input schema that a registration accepted. A nil
// schema accepts any input. Absent input is checked as null.
func CheckWorkflowInput(schema, input json.RawMessage) error {
	if len(schema) == 0 {
		return nil
	}
	compiled, err := compileWorkflowInputSchema(schema)
	if err != nil {
		return fmt.Errorf("check workflow input: %w", err)
	}
	return validateWorkflowInput(compiled, input)
}

// validateWorkflowInput checks input against a compiled input schema. Absent input is checked as null.
func validateWorkflowInput(compiled *jsonschema.Schema, input json.RawMessage) error {
	if len(bytes.TrimSpace(input)) == 0 {
		input = json.RawMessage("null")
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(input))
	if err != nil {
		return ErrWorkflowInputInvalid
	}
	if err := compiled.Validate(value); err != nil {
		return ErrWorkflowInputInvalid
	}
	return nil
}
