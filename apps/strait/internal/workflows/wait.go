package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"strait/internal/domain"
	"strait/internal/store"
)

// The steps that wait: sleep, sleep_until, wait_for_event, invoke, and a select over waits (protocol 1.0, section
// 7). Each is saved when it opens, with state waiting, and Strait resolves it. A save that opens waits holds only
// waits, and goes alone: it locks the event keys before the run (specs/workflowwaitlocks), so it never joins a
// group of plain saves.

// Limits of the steps that wait.
const (
	// MaxWait is the longest sleep and the longest timeout of a wait.
	MaxWait = 30 * 24 * time.Hour
	// MaxEventKeyRunes is the longest event key.
	MaxEventKeyRunes = 512
	// MaxSelectBranches is the most waits of one select in any project. The limit of the project is checked too.
	MaxSelectBranches = MaxRunBranches
	maxSlugRunes      = 255
	maxVersionRunes   = 128
)

// waitTypes are the step types that open a wait.
var waitTypes = []domain.StepType{
	domain.StepTypeSleep, domain.StepTypeSleepUntil, domain.StepTypeWaitForEvent, domain.StepTypeInvoke,
	domain.StepTypeSelect,
}

// WaitWire is the wait of a step on the wire: exactly one of ms, until, event and invoke.
type WaitWire struct {
	Ms        *int64           `json:"ms,omitempty"`
	Until     *time.Time       `json:"until,omitempty"`
	Event     string           `json:"event,omitempty"`
	Filter    json.RawMessage  `json:"filter,omitempty"`
	Invoke    *InvokeWire      `json:"invoke,omitempty"`
	Input     json.RawMessage  `json:"input,omitempty"`
	InputRef  *domain.ValueRef `json:"input_ref,omitempty"`
	TimeoutMs *int64           `json:"timeout_ms,omitempty"`
}

// InvokeWire names what an invoke starts.
type InvokeWire struct {
	Kind    string `json:"kind"`
	Slug    string `json:"slug"`
	Version string `json:"version,omitempty"`
}

// isWaitSave reports whether a save opens waits: its first step is waiting. checkSave refuses a save that mixes
// waits and steps that ended.
func isWaitSave(req *SaveRequest) bool {
	return len(req.Steps) > 0 && req.Steps[0].State == StepWaiting
}

// checkWaitSave refuses a save of waits that breaks a rule of protocol 1.0. A sleep above 30 days is not refused:
// it is saved as failed.
func checkWaitSave(req *SaveRequest) *ProtocolError {
	if len(req.Steps) == 0 || len(req.Steps) > MaxSaveSteps {
		return refuse(CodeBadRequest, "steps", fmt.Sprintf("a save has 1 to %d steps", MaxSaveSteps))
	}
	if req.Met != nil && *req.Met < 0 {
		return refuse(CodeBadRequest, "met", "must not be negative")
	}
	if req.Seen < 0 {
		return refuse(CodeBadRequest, "seen", "must not be negative")
	}
	seen := make(map[stepIdentity]bool, len(req.Steps))
	for i := range req.Steps {
		step := &req.Steps[i]
		field := fmt.Sprintf("steps[%d]", i)
		if step.State != StepWaiting {
			return refuse(CodeBadRequest, "steps", "a save opens waits or saves steps that ended, not both")
		}
		if err := checkWaitStep(step, field); err != nil {
			return err
		}
		id := stepIdentity{step.Branch, step.Name, step.Counter}
		if seen[id] {
			return refuse(CodeBadRequest, field, "the same step twice in one save")
		}
		seen[id] = true
	}
	return nil
}

func checkWaitStep(step *StepWrite, field string) *ProtocolError {
	if err := checkWaitIdentity(step, field); err != nil {
		return err
	}
	kind := domain.StepType(step.Type)
	if !slices.Contains(waitTypes, kind) {
		if kind.Valid() {
			return refuse(CodeBadRequest, field+".state", "is not a state a step of this type is saved in")
		}
		return refuse(CodeUnsupportedStepType, field+".type", "this server does not take steps of this type")
	}
	if err := checkWaitHasNoOutcome(step, field); err != nil {
		return err
	}
	if kind == domain.StepTypeSelect {
		return checkSelect(step, field)
	}
	if step.Branches != nil {
		return refuse(CodeBadRequest, field+".branches", "only a select has branches")
	}
	if step.Wait == nil {
		return refuse(CodeBadRequest, field+".wait", "a wait needs wait")
	}
	_, err := parseWait(kind, step.Wait, field+".wait")
	return err
}

// checkWaitHasNoOutcome refuses a wait that comes with what only an ended step has.
func checkWaitHasNoOutcome(step *StepWrite, field string) *ProtocolError {
	if step.Result != nil || step.ResultRef != nil || step.Error != nil || step.Retry != nil || step.DecidedBy != "" {
		return refuse(CodeBadRequest, field, "a wait opens with wait or branches only")
	}
	if step.Attempt > 1 {
		return refuse(CodeBadRequest, field+".attempt", "a wait has one try")
	}
	return nil
}

// checkWaitIdentity checks the name, branch and counter of a wait step.
func checkWaitIdentity(step *StepWrite, field string) *ProtocolError {
	if err := checkName(step.Name); err != nil {
		return refuse(CodeBadRequest, field+".name", err.Error())
	}
	if err := checkBranch(step.Branch); err != nil {
		return refuse(CodeBadRequest, field+".branch", err.Error())
	}
	if step.Counter < 0 || step.Counter > MaxCounter {
		return refuse(CodeBadRequest, field+".counter", fmt.Sprintf("is 0 to %d", MaxCounter))
	}
	return nil
}

// checkSelect checks a step.select (specs/workflowselect). A select is one journal row, opened waiting with one wait
// for each branch. Strait decides it: the first wait that resolves is saved on the row with its label in decided_by,
// and the waits of the other branches close in the same transaction, so every replay returns the same winner.
func checkSelect(step *StepWrite, field string) *ProtocolError {
	if step.Wait != nil {
		return refuse(CodeBadRequest, field+".wait", "a select has branches, not wait")
	}
	branches, err := selectBranches(step.Branches, field+".branches")
	if err != nil {
		return err
	}
	for _, branch := range branches {
		if _, err := parseWait("", branch.raw, field+".branches."+branch.label); err != nil {
			return err
		}
	}
	return nil
}

type selectBranch struct {
	label string
	raw   json.RawMessage
}

// selectBranches reads the branches of a select in the order the client wrote them, which decides between two
// waits that are met at once.
func selectBranches(raw json.RawMessage, field string) ([]selectBranch, *ProtocolError) {
	if raw == nil {
		return nil, refuse(CodeBadRequest, field, "a select needs branches")
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, refuse(CodeBadRequest, field, "is an object of waits")
	}
	var branches []selectBranch
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, refuse(CodeBadRequest, field, "is an object of waits")
		}
		label, _ := token.(string)
		if err := checkName(label); err != nil {
			return nil, refuse(CodeBadRequest, field, "a label "+err.Error())
		}
		var wait json.RawMessage
		if err := decoder.Decode(&wait); err != nil {
			return nil, refuse(CodeBadRequest, field+"."+label, "is a wait")
		}
		if slices.ContainsFunc(branches, func(b selectBranch) bool { return b.label == label }) {
			return nil, refuse(CodeBadRequest, field, "a label occurs twice")
		}
		branches = append(branches, selectBranch{label: label, raw: wait})
	}
	if len(branches) == 0 || len(branches) > MaxSelectBranches {
		return nil, refuse(CodeBadRequest, field, fmt.Sprintf("a select has 1 to %d branches", MaxSelectBranches))
	}
	return branches, nil
}

// parseWait reads one wait. kind is the type of its step, or empty for a branch of a select, whose wait says what
// it is by the field it has.
func parseWait(kind domain.StepType, raw json.RawMessage, field string) (store.WorkflowWaitSpec, *ProtocolError) {
	if err := checkJSON(raw); err != nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field, err.Error())
	}
	var wire WaitWire
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	if err := decoder.Decode(&wire); err != nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field, "is not a wait")
	}
	set := 0
	for _, has := range []bool{wire.Ms != nil, wire.Until != nil, wire.Event != "", wire.Invoke != nil} {
		if has {
			set++
		}
	}
	if set != 1 {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field, "has exactly one of ms, until, event and invoke")
	}
	if kind == "" {
		kind = waitKindOf(&wire)
	}
	switch kind {
	case domain.StepTypeSleep, domain.StepTypeSleepUntil:
		return parseSleep(kind, &wire, field)
	case domain.StepTypeWaitForEvent:
		return parseEventWait(&wire, field)
	case domain.StepTypeInvoke:
		return parseInvoke(&wire, field)
	default:
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field, "is not a wait of this step")
	}
}

func waitKindOf(wire *WaitWire) domain.StepType {
	switch {
	case wire.Ms != nil:
		return domain.StepTypeSleep
	case wire.Until != nil:
		return domain.StepTypeSleepUntil
	case wire.Event != "":
		return domain.StepTypeWaitForEvent
	default:
		return domain.StepTypeInvoke
	}
}

func parseSleep(kind domain.StepType, wire *WaitWire, field string) (store.WorkflowWaitSpec, *ProtocolError) {
	if wire.Filter != nil || wire.Input != nil || wire.InputRef != nil || wire.TimeoutMs != nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field, "a sleep has only ms or until")
	}
	spec := store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep}
	if kind == domain.StepTypeSleep {
		if wire.Ms == nil {
			return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".ms", "a sleep needs ms")
		}
		if *wire.Ms < 0 {
			return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".ms", "must not be negative")
		}
		if *wire.Ms > MaxWait.Milliseconds() {
			// Saved as a failed step, which the code can catch.
			spec.TooLong = true
			return spec, nil
		}
		spec.Sleep = time.Duration(*wire.Ms) * time.Millisecond
		return spec, nil
	}
	if wire.Until == nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".until", "a sleep_until needs until")
	}
	until := wire.Until.UTC()
	spec.Until = &until
	return spec, nil
}

func parseEventWait(wire *WaitWire, field string) (store.WorkflowWaitSpec, *ProtocolError) {
	if wire.Input != nil || wire.InputRef != nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field, "an event wait has no input")
	}
	if !utf8.ValidString(wire.Event) || utf8.RuneCountInString(wire.Event) > MaxEventKeyRunes ||
		hasControl(wire.Event) {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".event",
			fmt.Sprintf("is 1 to %d characters without control characters", MaxEventKeyRunes))
	}
	if strings.HasPrefix(wire.Event, domain.SpawnAwaitEventKeyPrefix) {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".event", serverEventKeyMessage)
	}
	filter, err := eventFilter(wire.Filter, field+".filter")
	if err != nil {
		return store.WorkflowWaitSpec{}, err
	}
	spec := store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: wire.Event, Filter: filter}
	timeout, err := waitTimeout(wire.TimeoutMs, field)
	if err != nil {
		return store.WorkflowWaitSpec{}, err
	}
	spec.Timeout = timeout
	return spec, nil
}

// eventFilter checks the filter of an event wait: absent, null, or an object jsonb can hold.
func eventFilter(filter json.RawMessage, field string) (json.RawMessage, *ProtocolError) {
	if filter == nil || string(filter) == "null" {
		return nil, nil
	}
	if len(filter) == 0 || filter[0] != '{' {
		return nil, refuse(CodeBadRequest, field, "is an object")
	}
	if err := checkJSONB(filter); err != nil {
		return nil, refuse(CodeBadRequest, field, err.Error())
	}
	return filter, nil
}

func parseInvoke(wire *WaitWire, field string) (store.WorkflowWaitSpec, *ProtocolError) {
	if wire.Filter != nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".filter", "an invoke has no filter")
	}
	if wire.Invoke == nil {
		return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".invoke", "an invoke needs invoke")
	}
	target := wire.Invoke
	if err := checkInvokeTarget(target, field+".invoke"); err != nil {
		return store.WorkflowWaitSpec{}, err
	}
	if err := checkInputRef(wire, field); err != nil {
		return store.WorkflowWaitSpec{}, err
	}
	if len(wire.Input) > MaxInlineResult {
		return store.WorkflowWaitSpec{}, refuse(CodeTooLarge, field+".input",
			fmt.Sprintf("an inline input has at most %d bytes", MaxInlineResult))
	}
	// The input is the payload of the child run.
	if len(wire.Input) > 0 {
		if err := checkJSONB(wire.Input); err != nil {
			return store.WorkflowWaitSpec{}, refuse(CodeBadRequest, field+".input", err.Error())
		}
	}
	timeout, err := waitTimeout(wire.TimeoutMs, field)
	if err != nil {
		return store.WorkflowWaitSpec{}, err
	}
	return store.WorkflowWaitSpec{Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
		Kind: target.Kind, Slug: target.Slug, Version: target.Version, Input: wire.Input, InputRef: wire.InputRef,
		TimeoutMs: timeout.Milliseconds(), InputField: field + ".input",
	}}, nil
}

// checkInputRef holds the shape of a reference to the input of an invoke, which the client uploaded because the input
// is over the inline limit: an input or a reference, not both, and a value of at most 10 MiB. Whether the value
// exists and is the run's is for the opening, which takes it (value_missing when it cannot).
func checkInputRef(wire *WaitWire, field string) *ProtocolError {
	ref := wire.InputRef
	switch {
	case ref == nil:
		return nil
	case wire.Input != nil:
		return refuse(CodeBadRequest, field+".input_ref", "an invoke has an input or a reference to it, not both")
	case ref.Size > domain.MaxValueSize:
		return refuse(CodeTooLarge, field+".input_ref", fmt.Sprintf("a value has at most %d bytes", domain.MaxValueSize))
	}
	if err := ref.Check(); err != nil {
		return refuse(CodeBadRequest, field+".input_ref", err.Error())
	}
	return nil
}

// checkInvokeTarget checks what an invoke names. A pipeline run is started by the pipeline engine, which cannot
// yet start one as the child of a run, so an invoke of a pipeline is a step this server does not take.
func checkInvokeTarget(target *InvokeWire, field string) *ProtocolError {
	switch target.Kind {
	case store.InvokeJob, store.InvokeWorkflow:
	case store.InvokePipeline:
		return refuse(CodeUnsupportedStepType, field+".kind", "this server cannot invoke a pipeline yet")
	default:
		return refuse(CodeBadRequest, field+".kind", "is job, pipeline or workflow")
	}
	if n := utf8.RuneCountInString(target.Slug); n < 1 || n > maxSlugRunes || !utf8.ValidString(target.Slug) || hasControl(target.Slug) {
		return refuse(CodeBadRequest, field+".slug", "is 1 to 255 characters without control characters")
	}
	if utf8.RuneCountInString(target.Version) > maxVersionRunes || !utf8.ValidString(target.Version) || hasControl(target.Version) {
		return refuse(CodeBadRequest, field+".version", "has at most 128 characters without control characters")
	}
	return nil
}

func hasControl(text string) bool { return strings.ContainsFunc(text, unicode.IsControl) }

func waitTimeout(ms *int64, field string) (time.Duration, *ProtocolError) {
	if ms == nil {
		return 0, nil
	}
	if *ms < 1 || *ms > MaxWait.Milliseconds() {
		return 0, refuse(CodeBadRequest, field+".timeout_ms", "is 1 ms to 30 days")
	}
	return time.Duration(*ms) * time.Millisecond, nil
}

// WaitStore is what opening waits needs of the database.
type WaitStore interface {
	OpenWorkflowWaits(ctx context.Context, open store.WorkflowWaitOpening, fits store.WaitFilter) (store.WorkflowSaveAnswer, error)
}

var _ WaitStore = (*store.Queries)(nil)

// errNoWaitStore is a Saver whose store cannot open waits.
var errNoWaitStore = errors.New("the store of the saver cannot open waits")

// openWaits saves a save of waits in a transaction of its own and answers it as Save does.
func (s *Saver) openWaits(ctx context.Context, caller Caller, req *SaveRequest) (*SaveReply, error) {
	waits, ok := s.db.(WaitStore)
	if !ok {
		return nil, errNoWaitStore
	}
	open, err := openingOf(caller, req)
	if err != nil {
		return nil, err
	}
	if err := checkFilters(s.filter, &open); err != nil {
		return nil, err
	}
	if err := s.loadInputRefs(ctx, caller, &open); err != nil {
		return nil, err
	}
	open.CheckInput = s.schemas.Check
	answer, err := waits.OpenWorkflowWaits(ctx, open, fitsWith(s.filter))
	if refused, ok := errors.AsType[*store.InvokeInputRefusedError](err); ok && errors.Is(refused.Err, domain.ErrWorkflowInputInvalid) {
		// The input of a child workflow is held to its input schema, as the input of a trigger is.
		return nil, refuse(CodeBadRequest, refused.Field, refused.Err.Error())
	}
	if err != nil {
		return nil, fmt.Errorf("open workflow waits: %w", err)
	}
	if refusal := refusalOf(answer.Verdict); refusal != nil {
		return nil, refusal
	}
	return s.reply(ctx, caller, req, store.WorkflowSave{ProjectID: caller.ProjectID}, answer)
}

// EventFilter evaluates the filter of an event wait against the payload of an event. The rules of a filter belong
// to the triggers module (internal/eventfilter, whose Eval this is); the wiring hands it in, so this module does
// not import another module's code.
type EventFilter func(filter, payload json.RawMessage) (bool, error)

// errNoEventFilter is the answer of a server that was given no EventFilter.
var errNoEventFilter = errors.New("this server evaluates no event filters")

// SetEventFilter sets how the saver evaluates the filters of event waits. Without one, a wait with a filter is
// refused.
func (s *Saver) SetEventFilter(filter EventFilter) {
	s.filter = filter
}

// fitsWith returns the check of a filter that the store runs on each candidate event. A wait without a filter
// fits every event; a filter that cannot be evaluated fits nothing, and the wait goes on.
func fitsWith(filter EventFilter) store.WaitFilter {
	return func(f, payload json.RawMessage) bool {
		if len(f) == 0 || string(f) == "null" {
			return true
		}
		if filter == nil {
			return false
		}
		ok, err := filter(f, payload)
		return err == nil && ok
	}
}

// checkFilters refuses an opening whose event waits have a filter that is not one of eq, ne and has.
func checkFilters(filter EventFilter, open *store.WorkflowWaitOpening) *ProtocolError {
	for i := range open.Steps {
		for _, wait := range open.Steps[i].Waits {
			if len(wait.Filter) == 0 {
				continue
			}
			if filter == nil {
				return refuse(CodeBadRequest, fmt.Sprintf("steps[%d].wait.filter", i), errNoEventFilter.Error())
			}
			if _, err := filter(wait.Filter, json.RawMessage(`{}`)); err != nil {
				return refuse(CodeBadRequest, fmt.Sprintf("steps[%d].wait.filter", i), "is not a filter of eq, ne and has")
			}
		}
	}
	return nil
}

// openingOf builds the opening of a checked save of waits.
func openingOf(caller Caller, req *SaveRequest) (store.WorkflowWaitOpening, error) {
	open := store.WorkflowWaitOpening{
		RunID: caller.RunID, ProjectID: caller.ProjectID, EnvironmentID: caller.EnvironmentID,
		Attempt: caller.Attempt, Claim: caller.Claim, WorkerID: caller.WorkerID, AssignmentID: caller.AssignmentID,
		Met: -1, MaxSteps: caller.MaxSteps, Steps: make([]store.WorkflowWaitStep, len(req.Steps)),
	}
	if open.MaxSteps <= 0 {
		open.MaxSteps = DefaultMaxSteps
	}
	if req.Met != nil {
		open.Met = *req.Met
	}
	for i := range req.Steps {
		step := &req.Steps[i]
		row := store.WorkflowWaitStep{
			Key: domain.StepKey(step.Branch, step.Name, step.Counter), Branch: step.Branch, Name: step.Name,
			Counter: step.Counter, Type: step.Type,
		}
		waits, err := waitsOf(step)
		if err != nil {
			return store.WorkflowWaitOpening{}, err
		}
		row.Waits = waits
		open.Steps[i] = row
	}
	return open, nil
}

// waitsOf returns the waits of a step: one, or one for each branch of a select in the order the client wrote them.
func waitsOf(step *StepWrite) ([]store.WorkflowWaitSpec, *ProtocolError) {
	if domain.StepType(step.Type) != domain.StepTypeSelect {
		spec, err := parseWait(domain.StepType(step.Type), step.Wait, "wait")
		if err != nil {
			return nil, err
		}
		return []store.WorkflowWaitSpec{spec}, nil
	}
	branches, err := selectBranches(step.Branches, "branches")
	if err != nil {
		return nil, err
	}
	waits := make([]store.WorkflowWaitSpec, 0, len(branches))
	for _, branch := range branches {
		spec, err := parseWait("", branch.raw, "branches."+branch.label)
		if err != nil {
			return nil, err
		}
		spec.Label = branch.label
		waits = append(waits, spec)
	}
	return waits, nil
}
