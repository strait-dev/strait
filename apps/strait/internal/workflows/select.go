package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"
	"unicode"
	"unicode/utf8"

	"strait/internal/domain"
	"strait/internal/store"
)

// step.select (protocol.md, section 7; specs/workflowselect). A select is one journal row, opened waiting with one
// wait for each branch: a sleep, a time, an event or a child run. Strait decides it: the first wait that resolves
// is saved on the row with its label in decided_by, and the waits of the other branches close in the same
// transaction. A wait that resolves later finds the row decided and changes nothing, so every replay returns the
// same winner.

// MaxWaitMs is the longest sleep or wait timeout: 30 days.
const MaxWaitMs = int64(30 * 24 * time.Hour / time.Millisecond)

const (
	maxInvokeVersionLength = 128
	timeLayoutMillis       = "2006-01-02T15:04:05.000Z"
)

// The kinds of run an invoke may start.
var invokeKinds = []string{"job", "pipeline", "workflow"}

// SelectBranch is one branch of a select: its label and the wait that decides it.
type SelectBranch struct {
	Label string
	Wait  SelectWait
}

// SelectWait is the wait of one branch of a select, as definitions.json has a wait. Exactly one of Ms, Until,
// Event and Invoke is set.
type SelectWait struct {
	Ms        *int64           `json:"ms,omitempty"`
	Until     *string          `json:"until,omitempty"`
	Event     *string          `json:"event,omitempty"`
	Filter    json.RawMessage  `json:"filter,omitempty"`
	Invoke    *InvokeTarget    `json:"invoke,omitempty"`
	Input     json.RawMessage  `json:"input,omitempty"`
	InputRef  *domain.ValueRef `json:"input_ref,omitempty"`
	TimeoutMs *int64           `json:"timeout_ms,omitempty"`
}

// InvokeTarget names the run an invoke starts.
type InvokeTarget struct {
	Kind    string `json:"kind"`
	Slug    string `json:"slug"`
	Version string `json:"version,omitempty"`
}

// Due returns when a branch that sleeps or waits for a time resolves, counted from opened, and false for a
// branch that waits for an event or a child without a timeout.
func (w *SelectWait) Due(opened time.Time) (time.Time, bool) {
	switch {
	case w.Ms != nil:
		return opened.Add(time.Duration(*w.Ms) * time.Millisecond), true
	case w.Until != nil:
		at, err := time.Parse(timeLayoutMillis, *w.Until)
		return at, err == nil
	case w.TimeoutMs != nil:
		return opened.Add(time.Duration(*w.TimeoutMs) * time.Millisecond), true
	default:
		return time.Time{}, false
	}
}

// ParseSelectBranches reads the branches of a select step in the order the client wrote them, and refuses what
// protocol 1.0 refuses: no branch, more than maxBranches (DefaultMaxBranches when 0), one label twice, a label
// that is no name, or a wait that is not exactly one sleep, time, event or child.
func ParseSelectBranches(raw json.RawMessage, maxBranches int) ([]SelectBranch, error) {
	if maxBranches <= 0 {
		maxBranches = DefaultMaxBranches
	}
	if err := checkJSON(raw); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, errors.New("is an object of waits by label")
	}
	var branches []SelectBranch
	seen := make(map[string]bool)
	for dec.More() {
		if len(branches) == maxBranches {
			return nil, fmt.Errorf("has at most %d branches", maxBranches)
		}
		branch, err := readSelectBranch(dec, seen)
		if err != nil {
			return nil, err
		}
		branches = append(branches, branch)
	}
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("is an object of waits by label: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("is one object of waits by label")
	}
	if len(branches) == 0 {
		return nil, errors.New("has at least one branch")
	}
	return branches, nil
}

// readSelectBranch reads the next label and its wait.
func readSelectBranch(dec *json.Decoder, seen map[string]bool) (SelectBranch, error) {
	token, err := dec.Token()
	if err != nil {
		return SelectBranch{}, fmt.Errorf("is an object of waits by label: %w", err)
	}
	label, _ := token.(string)
	if err := checkName(label); err != nil {
		return SelectBranch{}, fmt.Errorf("label %q: %w", label, err)
	}
	if seen[label] {
		// A reader keeps the last of two equal names, so a winner could not be told from its twin.
		return SelectBranch{}, fmt.Errorf("label %q occurs twice", label)
	}
	seen[label] = true
	var wait SelectWait
	if err := dec.Decode(&wait); err != nil {
		return SelectBranch{}, fmt.Errorf("the wait of %q is not a wait: %w", label, err)
	}
	if err := checkSelectWait(&wait); err != nil {
		return SelectBranch{}, fmt.Errorf("the wait of %q %w", label, err)
	}
	return SelectBranch{Label: label, Wait: wait}, nil
}

// checkSelectWait holds a wait to exactly one of a sleep, a time, an event and a child, each with only the fields
// of its kind.
func checkSelectWait(w *SelectWait) error {
	if err := checkWaitFields(w); err != nil {
		return err
	}
	switch {
	case w.Ms != nil:
		if *w.Ms < 0 || *w.Ms > MaxWaitMs {
			return fmt.Errorf("sleeps 0 to %d ms", MaxWaitMs)
		}
	case w.Until != nil:
		if _, err := time.Parse(timeLayoutMillis, *w.Until); err != nil || len(*w.Until) != len(timeLayoutMillis) {
			return errors.New("has a time in UTC to the millisecond")
		}
	case w.Event != nil:
		return checkEventWait(w)
	default:
		return checkInvokeWait(w)
	}
	return nil
}

// checkWaitFields holds a wait to one kind, and the fields that only some kinds have to those kinds.
func checkWaitFields(w *SelectWait) error {
	switch {
	case waitKinds(w) != 1:
		return errors.New("has exactly one of ms, until, event and invoke")
	case w.Filter != nil && w.Event == nil:
		return errors.New("has a filter only with an event")
	case (w.Input != nil || w.InputRef != nil) && w.Invoke == nil:
		return errors.New("has an input only with an invoke")
	case w.Input != nil && w.InputRef != nil:
		return errors.New("has an input or its reference, not both")
	}
	return checkWaitTimeout(w)
}

func waitKinds(w *SelectWait) int {
	kinds := 0
	for _, set := range []bool{w.Ms != nil, w.Until != nil, w.Event != nil, w.Invoke != nil} {
		if set {
			kinds++
		}
	}
	return kinds
}

// checkWaitTimeout holds a timeout to an event or a child, of 1 ms to 30 days.
func checkWaitTimeout(w *SelectWait) error {
	if w.TimeoutMs == nil {
		return nil
	}
	if w.Event == nil && w.Invoke == nil {
		return errors.New("has a timeout only with an event or an invoke")
	}
	if *w.TimeoutMs < 1 || *w.TimeoutMs > MaxWaitMs {
		return fmt.Errorf("has a timeout of 1 to %d ms", MaxWaitMs)
	}
	return nil
}

func checkEventWait(w *SelectWait) error {
	if n := utf8.RuneCountInString(*w.Event); n < 1 || n > domain.MaxWorkflowEventKeyLength || hasControl(*w.Event) {
		return fmt.Errorf("has an event key of 1 to %d characters without control characters", domain.MaxWorkflowEventKeyLength)
	}
	if w.Filter != nil && !bytes.HasPrefix(bytes.TrimSpace(w.Filter), []byte("{")) {
		return errors.New("has a filter that is an object")
	}
	return nil
}

func checkInvokeWait(w *SelectWait) error {
	if !slices.Contains(invokeKinds, w.Invoke.Kind) {
		return errors.New("invokes a job, a pipeline or a workflow")
	}
	if n := utf8.RuneCountInString(w.Invoke.Slug); n < 1 || n > domain.MaxWorkflowSlugLength || hasControl(w.Invoke.Slug) {
		return fmt.Errorf("invokes a slug of 1 to %d characters", domain.MaxWorkflowSlugLength)
	}
	if len(w.Invoke.Version) > maxInvokeVersionLength {
		return fmt.Errorf("invokes a version of at most %d characters", maxInvokeVersionLength)
	}
	if len(w.Input) > MaxInlineResult {
		return fmt.Errorf("has an inline input of at most %d bytes", MaxInlineResult)
	}
	return nil
}

func hasControl(text string) bool {
	for _, r := range text {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// CheckSelectStep checks a select that a save opens, and returns its branches. It is the check of the wait path
// that opens one wait for each branch.
func CheckSelectStep(step *StepWrite, field string, maxBranches int) ([]SelectBranch, *ProtocolError) {
	if domain.StepType(step.Type) != domain.StepTypeSelect {
		return nil, refuse(CodeBadRequest, field+".type", "is not a select")
	}
	if step.State != StepWaiting {
		return nil, refuse(CodeBadRequest, field+".state", "a select opens waiting")
	}
	if step.Wait != nil || step.Result != nil || step.ResultRef != nil || step.Error != nil || step.Retry != nil {
		return nil, refuse(CodeBadRequest, field, "a select opens with its branches only")
	}
	if err := checkBranchStep(step, field); err != nil {
		return nil, err
	}
	if step.Branches == nil {
		return nil, refuse(CodeBadRequest, field+".branches", "a select has branches")
	}
	branches, err := ParseSelectBranches(step.Branches, maxBranches)
	if err != nil {
		return nil, refuse(CodeBadRequest, field+".branches", err.Error())
	}
	return branches, nil
}

// SelectStore is what a select decision needs of the database.
type SelectStore interface {
	DecideWorkflowSelect(ctx context.Context, runID string, d store.WorkflowSelectDecision) (bool, error)
}

var _ SelectStore = (*store.Queries)(nil)

// DecideSelect saves the branch whose wait came first as the winner of the select of a run. It reports false when
// another branch decided it first: the select keeps that winner, and a late loser changes nothing (WFL-117,
// WFL-126). The caller holds the run locked, closes the waits of the other branches and moves the run in the same
// transaction.
func DecideSelect(ctx context.Context, db SelectStore, runID string, d store.WorkflowSelectDecision) (bool, error) {
	if err := checkName(d.Label); err != nil {
		return false, fmt.Errorf("decide select: label: %w", err)
	}
	decided, err := db.DecideWorkflowSelect(ctx, runID, d)
	if err != nil {
		return false, fmt.Errorf("decide select: %w", err)
	}
	return decided, nil
}
