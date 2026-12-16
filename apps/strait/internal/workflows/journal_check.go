package workflows

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"strait/internal/domain"
)

// Limits of protocol 1.0 that a save is checked against, as limits.json has them.
const (
	MaxSaveSteps       = 100
	MaxSaveBytes       = 1 << 20
	MaxNameRunes       = 255
	MaxBranchBytes     = 2048
	MaxCounter         = 99999
	MaxStepAttempt     = 100
	MaxTookMs          = 24 * 60 * 60 * 1000
	MaxJSONDepth       = 100
	MaxStepErrorBytes  = domain.MaxDeclaredErrorBytes
	MaxInlineResult    = domain.InlineValueLimit
	DefaultMaxSteps    = 1000
	DefaultMaxBranches = 200
	MaxInvokeDepth     = 10
	maxErrorTypeLength = 128
)

var (
	errorTypePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]*$`)
	branchSegment    = regexp.MustCompile(`^[^/:]+:(0|[1-9]\d*):[^/:]+$`)
)

// The step types a save may carry today. The waits (sleep, sleep_until, wait_for_event, invoke, select) open a wait
// that a timer, an event or a child must resolve, and are answered unsupported_step_type until that is built.
var savableTypes = map[domain.StepType][]string{
	domain.StepTypeRun:     {StepCompleted, StepFailed},
	domain.StepTypeCleanup: {StepCompleted, StepFailed},
	domain.StepTypeRace:    {StepCompleted, StepFailed},
	domain.StepTypeAll:     {StepFailed},
	domain.StepTypePatched: {StepCompleted},
	domain.StepTypeDefer:   {StepCompleted},
}

// The states of a journal row.
const (
	StepRunning   = "running"
	StepWaiting   = "waiting"
	StepCompleted = "completed"
	StepFailed    = "failed"
)

// checkSave refuses a save that breaks a rule of protocol 1.0, before it joins a group: anything that could fail
// for one save in the statement would fail every save of the group (specs/groupcommit, rule 1).
func checkSave(req *SaveRequest) *ProtocolError {
	if isWaitSave(req) {
		return checkWaitSave(req)
	}
	if len(req.Steps) == 0 || len(req.Steps) > MaxSaveSteps {
		return refuse(CodeBadRequest, "steps", fmt.Sprintf("a save has 1 to %d steps", MaxSaveSteps))
	}
	if req.Met != nil && *req.Met < 0 {
		return refuse(CodeBadRequest, "met", "must not be negative")
	}
	if req.Seen < 0 {
		return refuse(CodeBadRequest, "seen", "must not be negative")
	}
	return checkSaveSteps(req.Steps, req.validJSON)
}

// checkSaveSteps checks each step of a save, and that the save names a step once and either opens waits or saves
// steps that ended.
func checkSaveSteps(steps []StepWrite, validJSON bool) *ProtocolError {
	waits, ended := 0, 0
	seen := make(map[stepIdentity]bool, len(steps))
	for i := range steps {
		step := &steps[i]
		if err := checkStep(step, fmt.Sprintf("steps[%d]", i), validJSON); err != nil {
			return err
		}
		id := stepIdentity{step.Branch, step.Name, step.Counter}
		if seen[id] {
			return refuse(CodeBadRequest, fmt.Sprintf("steps[%d]", i), "the same step twice in one save")
		}
		seen[id] = true
		if step.State == StepWaiting {
			waits++
		} else {
			ended++
		}
	}
	if waits > 0 && ended > 0 {
		return refuse(CodeBadRequest, "steps", "a save opens waits or saves steps that ended, not both")
	}
	return nil
}

type stepIdentity struct {
	branch, name string
	counter      int
}

func checkStep(step *StepWrite, field string, validJSON bool) *ProtocolError {
	if err := checkStepFields(step, field); err != nil {
		return err
	}
	states, known := savableTypes[domain.StepType(step.Type)]
	if !known {
		return refuse(CodeUnsupportedStepType, field+".type", "this server does not take steps of this type")
	}
	if !slices.Contains(states, step.State) {
		return refuse(CodeBadRequest, field+".state", "is not a state a step of this type is saved in")
	}
	if err := checkPatched(step, field); err != nil {
		return err
	}
	if err := checkResultRef(step, field); err != nil {
		return err
	}
	if step.Wait != nil || step.Branches != nil {
		return refuse(CodeBadRequest, field, "only a wait opens with wait or branches")
	}
	if err := checkBranchStep(step, field); err != nil {
		return err
	}
	return checkStepValues(step, field, validJSON)
}

// checkResultRef holds the shape of a reference to a large result: a completed step has it in place of an inline
// result, and only a value of at most 10 MiB has one. Whether the value exists and is the run's is for the save
// statement, which takes it (value_missing when it cannot).
func checkResultRef(step *StepWrite, field string) *ProtocolError {
	ref := step.ResultRef
	if ref == nil {
		return nil
	}
	switch {
	case step.State != StepCompleted:
		return refuse(CodeBadRequest, field+".result_ref", "only a completed step has a result")
	case step.Result != nil:
		return refuse(CodeBadRequest, field+".result_ref", "a step has a result or a reference to it, not both")
	case ref.Size > domain.MaxValueSize:
		return refuse(CodeTooLarge, field+".result_ref", fmt.Sprintf("a value has at most %d bytes", domain.MaxValueSize))
	}
	if err := ref.Check(); err != nil {
		return refuse(CodeBadRequest, field+".result_ref", err.Error())
	}
	return nil
}

func checkStepValues(step *StepWrite, field string, validJSON bool) *ProtocolError {
	if err := checkStepOutcome(step, field); err != nil {
		return err
	}
	if step.Result != nil {
		if len(step.Result) > MaxInlineResult {
			return refuse(CodeTooLarge, field+".result", fmt.Sprintf("an inline result has at most %d bytes", MaxInlineResult))
		}
		if err := checkValue(step.Result, validJSON); err != nil {
			return refuse(CodeBadRequest, field+".result", err.Error())
		}
	}
	if step.DecidedBy != "" {
		if err := checkName(step.DecidedBy); err != nil {
			return refuse(CodeBadRequest, field+".decided_by", err.Error())
		}
	}
	return nil
}

// checkStepOutcome holds the error, the result and the retry policy of a step to its state: only a failed step has
// an error and a policy, and it has no result.
func checkStepOutcome(step *StepWrite, field string) *ProtocolError {
	if step.State != StepFailed {
		if step.Error != nil || step.Retry != nil {
			return refuse(CodeBadRequest, field+".error", "only a failed step has an error or a retry")
		}
		return nil
	}
	switch {
	case step.Error == nil:
		return refuse(CodeBadRequest, field+".error", "a failed step has an error")
	case step.Result != nil:
		return refuse(CodeBadRequest, field+".result", "a failed step has no result")
	}
	if err := checkStepError(step.Error); err != nil {
		return refuse(CodeBadRequest, field+".error", err.Error())
	}
	if step.Retry != nil {
		if _, err := parseRetryPolicy(step.Retry); err != nil {
			return refuse(CodeBadRequest, field+".retry", err.Error())
		}
	}
	return nil
}

// checkStepFields checks the name, branch and numbers of a step.
func checkStepFields(step *StepWrite, field string) *ProtocolError {
	if err := checkName(step.Name); err != nil {
		return refuse(CodeBadRequest, field+".name", err.Error())
	}
	if err := checkBranch(step.Branch); err != nil {
		return refuse(CodeBadRequest, field+".branch", err.Error())
	}
	if step.Counter < 0 || step.Counter > MaxCounter {
		return refuse(CodeBadRequest, field+".counter", fmt.Sprintf("is 0 to %d", MaxCounter))
	}
	if step.Attempt < 0 || step.Attempt > MaxStepAttempt {
		return refuse(CodeBadRequest, field+".attempt", fmt.Sprintf("is 1 to %d", MaxStepAttempt))
	}
	if step.TookMs < 0 || step.TookMs > MaxTookMs {
		return refuse(CodeBadRequest, field+".took_ms", "is out of range")
	}
	return nil
}

// checkName holds a step name or a label to 1 to 255 code points without control characters. A name is not
// normalized: two spellings of one letter are two names.
func checkName(name string) error {
	if !utf8.ValidString(name) {
		return errNotUTF8
	}
	n := utf8.RuneCountInString(name)
	if n < 1 || n > MaxNameRunes {
		return fmt.Errorf("has 1 to %d characters", MaxNameRunes)
	}
	if strings.ContainsFunc(name, unicode.IsControl) {
		return errors.New("has a control character")
	}
	return nil
}

// checkBranch holds a branch path to the form group:counter:label, joined by "/", in at most 2,048 bytes.
func checkBranch(branch string) error {
	if branch == "" {
		return nil
	}
	if len(branch) > MaxBranchBytes || !utf8.ValidString(branch) {
		return fmt.Errorf("is at most %d bytes of UTF-8", MaxBranchBytes)
	}
	for segment := range strings.SplitSeq(branch, "/") {
		if !branchSegment.MatchString(segment) || strings.ContainsFunc(segment, unicode.IsControl) {
			return errors.New("is a list of group:counter:label")
		}
	}
	return nil
}

func checkStepError(e *StepError) error {
	if len(e.Type) > maxErrorTypeLength || (e.Type != "" && !errorTypePattern.MatchString(e.Type)) {
		return fmt.Errorf("type is a letter, then letters, digits and _ . : -, at most %d", maxErrorTypeLength)
	}
	if !utf8.ValidString(e.Message) {
		return errNotUTF8
	}
	if len(e.Type)+len(e.Message)+len(e.Data) > MaxStepErrorBytes {
		return fmt.Errorf("type, message and data have at most %d bytes together", MaxStepErrorBytes)
	}
	if e.RetryAfterMs < 0 {
		return errors.New("retry_after_ms must not be negative")
	}
	if e.Data != nil {
		return checkJSON(e.Data)
	}
	return nil
}

var errNotUTF8 = errors.New("is not valid UTF-8")

// checkValue is checkJSON for a value that json.Unmarshal has already checked as JSON when validJSON is set: only
// its UTF-8 and its depth are left to check.
func checkValue(raw json.RawMessage, validJSON bool) error {
	if !validJSON {
		return checkJSON(raw)
	}
	if !utf8.Valid(raw) {
		return errNotUTF8
	}
	if jsonDepth(raw) > MaxJSONDepth {
		return fmt.Errorf("nests deeper than %d", MaxJSONDepth)
	}
	return nil
}

// checkJSON refuses a value the journal cannot keep as the client sent it: not JSON, not UTF-8, or nested deeper
// than 100.
func checkJSON(raw json.RawMessage) error {
	if !utf8.Valid(raw) {
		return errNotUTF8
	}
	if !json.Valid(raw) {
		return errors.New("is not JSON")
	}
	if jsonDepth(raw) > MaxJSONDepth {
		return fmt.Errorf("nests deeper than %d", MaxJSONDepth)
	}
	return nil
}

// jsonDepth returns how deep valid JSON nests. It skips the text of strings.
func jsonDepth(raw []byte) int {
	depth, deepest := 0, 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			i = stringEnd(raw, i)
		case '{', '[':
			depth++
			deepest = max(deepest, depth)
		case '}', ']':
			depth--
		}
	}
	return deepest
}

// stringEnd returns the index of the quote that closes the string opened at start.
func stringEnd(raw []byte, start int) int {
	for i := start + 1; i < len(raw); i++ {
		switch raw[i] {
		case '\\':
			i++
		case '"':
			return i
		}
	}
	return len(raw)
}

// serverEventKeyMessage refuses an event key that only the server writes: a run waits on spawn-await:<child> for
// a child it started, and a wait of customer code on such a key could end with the child of another run (EVT-355).
const serverEventKeyMessage = "an event key that starts with " + domain.SpawnAwaitEventKeyPrefix + " is the server's"

// errUnstorableJSON is JSON that jsonb refuses though it is valid JSON.
var errUnstorableJSON = errors.New("holds a NUL, half of a surrogate pair or a number out of range")

// checkJSONB refuses a value that a jsonb column cannot hold: the filter of an event wait, or the input of an
// invoke, which is the payload of the child run. Unlike a step result, which is json and kept as sent, such a value
// would fail the statement that writes it, and the client would send the same save again for ever.
func checkJSONB(raw json.RawMessage) error {
	if err := checkJSON(raw); err != nil {
		return err
	}
	if hasUnstorableEscape(raw) {
		return errUnstorableJSON
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errUnstorableJSON
		}
		if n, ok := tok.(json.Number); ok {
			if _, err := n.Float64(); err != nil {
				return errUnstorableJSON
			}
		}
	}
}

// escapeLen is the length of one \uXXXX escape.
const escapeLen = 6

// hasUnstorableEscape finds an escape inside a string of raw, valid JSON, that jsonb refuses: \u0000, a high
// surrogate with no low one after it, or a low one with no high one before it.
func hasUnstorableEscape(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case !inString:
			inString = c == '"'
		case c == '"':
			inString = false
		case c == '\\':
			skip, unstorable := escapeAt(raw, i)
			if unstorable {
				return true
			}
			i += skip
		}
	}
	return false
}

// escapeAt reads the escape at raw[at] of valid JSON and returns how many bytes after its backslash it takes,
// and whether jsonb refuses it.
func escapeAt(raw []byte, at int) (int, bool) {
	if raw[at+1] != 'u' {
		return 1, false
	}
	code := escapedUnit(raw, at)
	switch {
	case code == 0, code >= 0xDC00 && code <= 0xDFFF:
		return 0, true
	case code >= 0xD800 && code <= 0xDBFF:
		next := at + escapeLen
		if next+escapeLen > len(raw) || raw[next] != '\\' || raw[next+1] != 'u' {
			return 0, true
		}
		if low := escapedUnit(raw, next); low < 0xDC00 || low > 0xDFFF {
			return 0, true
		}
		return 2*escapeLen - 1, false
	default:
		return escapeLen - 1, false
	}
}

// escapedUnit reads the four hex digits of the \u escape at raw[at] of valid JSON.
func escapedUnit(raw []byte, at int) uint64 {
	code, _ := strconv.ParseUint(string(raw[at+2:at+escapeLen]), 16, 16)
	return code
}
