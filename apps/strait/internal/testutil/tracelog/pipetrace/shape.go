package pipetrace

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"strait/internal/testutil/tracelog"
)

// step is what the model needs of a step of the run's version.
type step struct {
	Ref       string   `json:"step_ref"`
	DependsOn []string `json:"depends_on"`
	OnFailure string   `json:"on_failure"`
	StepType  string   `json:"step_type"`
	CostGate  int64    `json:"cost_gate_threshold_microusd"`
}

// shape is the steps of one run, in the order of their refs.
type shape struct {
	refs  []string
	steps map[string]step
	// carried is the steps the run was inserted with completed: the ones a retry took over.
	carried []string
	// unstartable is the steps that failed without a start, see neverStarted.
	unstartable []string
}

// kind is the kind of a step in the model: a step that runs a job run or a
// child pipeline is "job", one that waits on an approval, an event or a sleep is
// "wait".
func (s step) kind() string {
	switch s.StepType {
	case "approval", "wait_for_event", "sleep":
		return "wait"
	default:
		return "job"
	}
}

func (s step) policy() string {
	if s.OnFailure == "" {
		return "fail_pipeline"
	}
	return s.OnFailure
}

// shapeOf is the steps the log names: the step runs of the run, with the
// dependencies, kinds and policies of its version. A dependency with no step run
// is left out.
func shapeOf(moves []move) (shape, error) {
	sh := shape{steps: map[string]step{}}
	var defined []step
	for _, m := range moves {
		if m.step == nil && m.steps != nil {
			if err := json.Unmarshal(m.steps, &defined); err != nil {
				return sh, fmt.Errorf("read the steps of the version: %w", err)
			}
		}
		if m.step != nil {
			sh.steps[*m.step] = step{Ref: *m.step}
			if m.inserted && deref(m.state) == "completed" {
				sh.carried = append(sh.carried, *m.step)
			}
		}
	}
	for _, d := range defined {
		if _, ok := sh.steps[d.Ref]; ok {
			d.DependsOn = slices.DeleteFunc(slices.Clone(d.DependsOn), func(dep string) bool {
				_, has := sh.steps[dep]
				return !has
			})
			sh.steps[d.Ref] = d
		}
	}
	for ref := range sh.steps {
		sh.refs = append(sh.refs, ref)
	}
	slices.Sort(sh.refs)
	sh.unstartable = neverStarted(sh, moves)
	return sh, nil
}

// neverStarted is the steps with no cost gate that run a job run or a child pipeline and that failed from
// waiting: their definition or their data kept them from starting. A step that waits fails from waiting
// when its wait does, and the model takes one that could not start for that.
func neverStarted(sh shape, moves []move) []string {
	var refs []string
	status := map[string]string{}
	for _, m := range moves {
		if m.step == nil {
			continue
		}
		if st := sh.steps[*m.step]; deref(m.state) == "failed" && status[*m.step] == "waiting" && st.kind() == "job" && st.CostGate <= 0 {
			refs = append(refs, *m.step)
		}
		status[*m.step] = deref(m.state)
	}
	slices.Sort(refs)
	return slices.Compact(refs)
}

// module is a module that extends PipelineRun with the steps of the run in place
// of its two steps a and b.
func (sh shape) module() string {
	var b strings.Builder
	b.WriteString("---- MODULE RunShape ----\nEXTENDS PipelineRun\n")
	quoted := make([]string, len(sh.refs))
	for i, ref := range sh.refs {
		quoted[i] = strconv.Quote(ref)
	}
	fmt.Fprintf(&b, "StepsShape == {%s}\n", strings.Join(quoted, ", "))
	cases := func(name string, value func(step) string) {
		arms := make([]string, len(sh.refs))
		for i, ref := range sh.refs {
			arms[i] = fmt.Sprintf("s = %s -> %s", strconv.Quote(ref), value(sh.steps[ref]))
		}
		if len(arms) == 0 {
			fmt.Fprintf(&b, "%s(s) == %s\n", name, value(step{}))
			return
		}
		fmt.Fprintf(&b, "%s(s) == CASE %s\n", name, strings.Join(arms, "\n  [] "))
	}
	cases("KindShape", func(s step) string { return strconv.Quote(s.kind()) })
	cases("GatedShape", func(s step) string {
		return strings.ToUpper(strconv.FormatBool(s.kind() == "job" && s.CostGate > 0))
	})
	carried := make([]string, len(sh.carried))
	for i, ref := range sh.carried {
		carried[i] = strconv.Quote(ref)
	}
	slices.Sort(carried)
	fmt.Fprintf(&b, "CarryShape == {{%s}}\n", strings.Join(carried, ", "))
	unstartable := make([]string, len(sh.unstartable))
	for i, ref := range sh.unstartable {
		unstartable[i] = strconv.Quote(ref)
	}
	fmt.Fprintf(&b, "UnstartableShape == {%s}\n", strings.Join(unstartable, ", "))
	cases("PolicyShape", func(s step) string { return strconv.Quote(s.policy()) })
	cases("DepsShape", func(s step) string {
		deps := make([]string, len(s.DependsOn))
		for i, d := range s.DependsOn {
			deps[i] = strconv.Quote(d)
		}
		return "{" + strings.Join(deps, ", ") + "}"
	})
	b.WriteString("====\n")
	return b.String()
}

// features are the moves of specs/pipelinerun a recorded run can need. A move the
// recording never shows is turned off: that only takes behaviours away from the
// model, so a run that conforms without it conforms with it too, and the checker
// has fewer hidden steps to try.
type features struct {
	// holds: a step went from pending to waiting.
	holds bool
	// skips: a step was skipped in a transaction where no step failed, by its
	// condition or by an operator.
	skips bool
	// operated: a step that had not started completed at once, which only an
	// operator does.
	operated bool
	// cancels: a step was canceled with its own job run, see canceledAlone.
	cancels bool
	// repairs: a step can wait with a start time, which the reaper repairs.
	repairs bool
}

// featuresOf reads from the moves of a run which moves of the model it needs.
func featuresOf(sh shape, moves []move) features {
	var f features
	for _, ref := range sh.refs {
		if st := sh.steps[ref]; st.kind() == "wait" || st.CostGate > 0 {
			f.repairs = true
		}
	}
	byTx := map[string][]move{}
	for _, m := range moves {
		byTx[m.tx] = append(byTx[m.tx], m)
	}
	failing := map[string]bool{}
	for tx, writes := range byTx {
		canceled := canceledAlone(writes) > 0
		failing[tx] = canceled || stepFails(writes)
		// A step can fail beside one that is canceled, when their job runs end together.
		f.cancels = f.cancels || canceled || stepFails(writes) && !endsRun(writes) &&
			slices.ContainsFunc(writes, func(w move) bool { return w.step != nil && deref(w.state) == "canceled" })
	}
	status := map[string]string{}
	for _, m := range moves {
		if m.step == nil {
			continue
		}
		from, to := status[*m.step], deref(m.state)
		status[*m.step] = to
		if m.inserted {
			continue
		}
		switch {
		case from == "pending" && to == "waiting":
			f.holds = true
		case to == "skipped" && !failing[m.tx]:
			f.skips = true
		case to == "completed" && (from == "pending" || from == "waiting" && sh.steps[*m.step].kind() == "job"):
			f.operated = true
		}
	}
	return f
}

// config is the configuration of specs/pipelinerun with the steps of the run,
// every pause the run took, the timeouts of its wait steps, and the moves it needs.
func config(base string, pauses int, f features) (string, error) {
	flag := func(on bool) string { return strings.ToUpper(strconv.FormatBool(on)) }
	repairs := 0
	if f.repairs {
		repairs = 1
	}
	replaced := strings.NewReplacer(
		"CONSTANTS\n", "CONSTANTS\n  Steps <- StepsShape\n  Kind <- KindShape\n  PolicyOf <- PolicyShape\n  Deps <- DepsShape\n  Gated <- GatedShape\n  CarryCandidates <- CarryShape\n",
		"Unstartable = {}\n", "Unstartable <- UnstartableShape\n",
		"Pauses = 1\n", "Pauses = "+strconv.Itoa(pauses)+"\n",
		"WaitTimeouts = FALSE\n", "WaitTimeouts = TRUE\n",
		"Holds = TRUE\n", "Holds = "+flag(f.holds)+"\n",
		"Conditions = TRUE\n", "Conditions = "+flag(f.skips)+"\n",
		"OperatorMoves = TRUE\n", "OperatorMoves = "+flag(f.skips || f.operated)+"\n",
		"Repairs = 1\n", "Repairs = "+strconv.Itoa(repairs)+"\n",
		"CancelsJobs = FALSE\n", "CancelsJobs = "+flag(f.cancels)+"\n",
	).Replace(base)
	for _, want := range []string{
		"Steps <- StepsShape", "Pauses = " + strconv.Itoa(pauses) + "\n", "WaitTimeouts = TRUE\n",
		"Holds = " + flag(f.holds) + "\n", "Conditions = " + flag(f.skips) + "\n",
		"OperatorMoves = " + flag(f.skips || f.operated) + "\n", "Repairs = " + strconv.Itoa(repairs) + "\n",
		"CancelsJobs = " + flag(f.cancels) + "\n", "Unstartable <- UnstartableShape\n",
	} {
		if !strings.Contains(replaced, want) {
			return "", fmt.Errorf("specs/pipelinerun/PipelineRun.cfg changed its shape: no %q", want)
		}
	}
	return replaced, nil
}

// specsDir finds specs/pipelinerun from the package directory of the test.
func specsDir() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("find the specs: %w", err)
	}
	for {
		candidate := filepath.Join(dir, "specs", "pipelinerun")
		if _, err := os.Stat(filepath.Join(candidate, "PipelineRun.tla")); err == nil {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no specs/pipelinerun above %s", dir)
		}
		dir = parent
	}
}

// line is the state after one transaction of the code.
type line struct {
	// moves is the steps of the model the line needs, writes the variables it
	// changes.
	moves, writes int
	run           string
	undo          string
	sr            map[string]string
	kept          bool
}

// lines replays the moves of one run from the state it was inserted in, which
// the first state of specs/pipelinerun must allow: the run is running, and each
// step is pending, waiting for a dependency, or completed when a retry took it
// over. The writes of the transaction that inserted the run follow as lines of
// their own.
func lines(sh shape, moves []move) (first line, out []line, pauses int) {
	first = line{run: "running", undo: "none", sr: map[string]string{}, kept: true}
	for _, ref := range sh.refs {
		first.sr[ref] = "pending"
	}
	later := make([]move, 0, len(moves))
	for _, m := range moves {
		switch {
		case m.inserted && m.step != nil:
			first.sr[*m.step] = deref(m.state)
		case m.inserted:
			first.run, first.undo = deref(m.state), deref(m.undo)
		default:
			later = append(later, m)
		}
	}
	out, pauses = linesFrom(first, later, true)
	return first, out, pauses
}

// linesFrom replays the moves of one run from the state from, one line for each
// transaction, in the order of its last move. A transaction holds the lock of the
// run for its writes, so its last move comes before the first one of the next.
//
// With split, a transaction that only starts or ends steps is one line for each
// write: specs/pipelinerun takes each start (Begin) and each end (StepOk) as a
// step of its own, so the state after each write is a state of the model, and a
// fan-out of many steps does not need as many hidden steps.
func linesFrom(from line, moves []move, split bool) (out []line, pauses int) {
	last := map[string]int{}
	byTx := map[string][]move{}
	for i, m := range moves {
		last[m.tx] = i
		byTx[m.tx] = append(byTx[m.tx], m)
	}
	cur := from
	for i, m := range moves {
		if last[m.tx] != i {
			continue
		}
		writes := changes(cur, byTx[m.tx])
		if len(writes) == 0 {
			continue
		}
		if split && startsOrEnds(writes) {
			for _, w := range writes {
				cur = applyAll(cur, []move{w})
				out = append(out, cur)
			}
			continue
		}
		cur = applyAll(cur, writes)
		out = append(out, cur)
	}
	for i, l := range out {
		prev := from.run
		if i > 0 {
			prev = out[i-1].run
		}
		if prev != "paused" && l.run == "paused" {
			pauses++
		}
	}
	return out, pauses
}

// stepFails reports whether a transaction fails a step.
func stepFails(writes []move) bool {
	return slices.ContainsFunc(writes, func(w move) bool { return w.step != nil && deref(w.state) == "failed" })
}

// endsRun reports whether a transaction ends the run.
func endsRun(writes []move) bool {
	return slices.ContainsFunc(writes, func(w move) bool {
		return w.step == nil && deref(w.state) != "running" && deref(w.state) != "paused"
	})
}

// canceledAlone is how many steps of the model a transaction needs for steps that were
// canceled with their own job run, and not because their run ended. When a run fails and no
// step of it did, one canceled step failed it and the others went with it.
func canceledAlone(writes []move) int {
	canceled, ended := 0, ""
	for _, w := range writes {
		switch state := deref(w.state); {
		case w.step != nil && state == "canceled":
			canceled++
		case w.step == nil && state != "running" && state != "paused":
			ended = state
		}
	}
	switch {
	case ended == "canceled" || ended == "timed_out" || stepFails(writes):
		return 0
	case ended == "failed":
		return min(canceled, 1)
	default:
		return canceled
	}
}

// applyAll is the state after the writes.
func applyAll(from line, writes []move) line {
	next := line{run: from.run, undo: from.undo, sr: maps.Clone(from.sr), kept: from.kept}
	if next.sr == nil {
		next.sr = map[string]string{}
	}
	// A step that fails or is canceled under skip_dependents skips the steps after
	// it in its own step of the model. Any other skip is a step of its own: a
	// condition that is false, or an operator.
	canceled := canceledAlone(writes)
	failing := canceled > 0 || stepFails(writes)
	next.moves += canceled
	for _, w := range writes {
		next.writes++
		switch {
		case w.step != nil:
			// A cancel of a step with its run is part of the step of the model that
			// ends the run. canceledAlone counts the others.
			if st := deref(w.state); st != "canceled" && (st != "skipped" || !failing) {
				next.moves++
			}
			next.sr[*w.step] = deref(w.state)
		case w.state == nil:
			next.moves++
			next.kept = false
		default:
			next.moves++
			if deref(w.undo) != next.undo && deref(w.state) != next.run {
				// The run and its undo move in one statement: two steps of the tables.
				next.writes++
			}
			next.run = deref(w.state)
			next.undo = deref(w.undo)
		}
	}
	return next
}

// changes is the writes of a transaction that change the state they write: the
// insert of a run and of its steps only restates the first state of the model.
func changes(from line, writes []move) []move {
	run, undo, kept := from.run, from.undo, from.kept
	sr := maps.Clone(from.sr)
	out := make([]move, 0, len(writes))
	for _, w := range writes {
		switch {
		case w.step != nil:
			if sr[*w.step] == deref(w.state) {
				continue
			}
			sr[*w.step] = deref(w.state)
		case w.state == nil:
			if !kept {
				continue
			}
			kept = false
		default:
			if run == deref(w.state) && undo == deref(w.undo) {
				continue
			}
			run, undo = deref(w.state), deref(w.undo)
		}
		out = append(out, w)
	}
	return out
}

// startsOrEnds reports whether a transaction writes only steps, each to a state
// that one step of the model makes on its own.
func startsOrEnds(writes []move) bool {
	for _, w := range writes {
		if w.step == nil {
			return false
		}
		switch deref(w.state) {
		case "running", "waiting", "completed", "skipped":
		default:
			return false
		}
	}
	return len(writes) > 1
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (l line) state() tracelog.State {
	sr := make(map[string]any, len(l.sr))
	for k, v := range l.sr {
		sr[k] = v
	}
	return tracelog.State{"run": l.run, "undo": l.undo, "sr": sr, "kept": l.kept}
}

// checkRun writes the model with the steps of the run beside the recorded run in
// dir, and returns the run and the model to check it against.
func checkRun(dir string, moves []move) (*tracelog.Log, tracelog.Model, string, error) {
	sh, err := shapeOf(moves)
	if err != nil {
		return nil, tracelog.Model{}, "", err
	}
	first, rest, pauses := lines(sh, moves)
	log := &tracelog.Log{}
	log.See(first.state())
	// A line of k steps of the model follows k-1 hidden ones. The one more is the
	// completion check, which changes only the check the run is owed.
	hidden := 1
	for _, l := range rest {
		log.See(l.state())
		hidden = max(hidden, l.moves)
	}
	src, err := specsDir()
	if err != nil {
		return nil, tracelog.Model{}, "", err
	}
	for _, name := range []string{"PipelineRun.tla", "RunFSM.tla", "StepRunFSM.tla"} {
		body, err := os.ReadFile(filepath.Join(src, name))
		if err != nil {
			return nil, tracelog.Model{}, "", fmt.Errorf("read the model: %w", err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			return nil, tracelog.Model{}, "", fmt.Errorf("copy the model: %w", err)
		}
	}
	base, err := os.ReadFile(filepath.Join(src, "PipelineRun.cfg"))
	if err != nil {
		return nil, tracelog.Model{}, "", fmt.Errorf("read the configuration: %w", err)
	}
	cfgBody, err := config(string(base), pauses, featuresOf(sh, moves))
	if err != nil {
		return nil, tracelog.Model{}, "", err
	}
	m := tracelog.Model{Spec: filepath.Join(dir, "RunShape.tla"), Config: filepath.Join(dir, "RunShape.cfg"), Hidden: hidden}
	if err := os.WriteFile(m.Spec, []byte(sh.module()), 0o600); err != nil {
		return nil, tracelog.Model{}, "", fmt.Errorf("write the model: %w", err)
	}
	if err := os.WriteFile(m.Config, []byte(cfgBody), 0o600); err != nil {
		return nil, tracelog.Model{}, "", fmt.Errorf("write the configuration: %w", err)
	}
	return log, m, fmt.Sprintf("%d lines against specs/pipelinerun, with its steps:\n%s", len(rest)+1, sh.module()), nil
}

// CheckRun checks the logged moves of one pipeline run against
// specs/pipelinerun, with the run's own steps in place of the model's two.
func CheckRun(t *testing.T, runID string, moves []move) {
	t.Helper()
	log, m, about, err := checkRun(t.TempDir(), moves)
	if err != nil {
		t.Errorf("pipeline run %s: %v", runID, err)
		return
	}
	t.Logf("pipeline run %s: %s", runID, about)
	tracelog.Conform(t, log, m)
}
