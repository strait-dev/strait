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
}

// shape is the steps of one run, in the order of their refs.
type shape struct {
	refs  []string
	steps map[string]step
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
	return sh, nil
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
	cases("PolicyShape", func(s step) string { return strconv.Quote(s.policy()) })
	cases("DepsShape", func(s step) string {
		deps := make([]string, len(s.DependsOn))
		for i, d := range s.DependsOn {
			deps[i] = strconv.Quote(d)
		}
		return "{" + strings.Join(deps, ", ") + "}"
	})
	// startStep: a step starts when each dependency completed, or failed under continue.
	b.WriteString("DepsMetShape(s) == \\A d \\in DepsShape(s) : sr[d] = \"completed\" \\/ (sr[d] = \"failed\" /\\ PolicyShape(d) = \"continue\")\n====\n")
	return b.String()
}

// config is the configuration of specs/pipelinerun with the steps of the run,
// every pause the run took, and the timeouts of its wait steps.
func config(base string, pauses int) (string, error) {
	replaced := strings.NewReplacer(
		"CONSTANTS\n", "CONSTANTS\n  Steps <- StepsShape\n  Kind <- KindShape\n  PolicyOf <- PolicyShape\n  DepsMet <- DepsMetShape\n",
		"Pauses = 1\n", "Pauses = "+strconv.Itoa(pauses)+"\n",
		"WaitTimeouts = FALSE\n", "WaitTimeouts = TRUE\n",
	).Replace(base)
	for _, want := range []string{"Steps <- StepsShape", "Pauses = " + strconv.Itoa(pauses) + "\n", "WaitTimeouts = TRUE\n"} {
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

// lines replays the moves of one run from the first state of specs/pipelinerun:
// the run is inserted running with every step pending.
func lines(sh shape, moves []move) (first line, out []line, pauses int) {
	first = line{run: "running", undo: "none", sr: map[string]string{}, kept: true}
	for _, ref := range sh.refs {
		first.sr[ref] = "pending"
	}
	out, pauses = linesFrom(first, moves, true)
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

// applyAll is the state after the writes.
func applyAll(from line, writes []move) line {
	next := line{run: from.run, undo: from.undo, sr: maps.Clone(from.sr), kept: from.kept}
	if next.sr == nil {
		next.sr = map[string]string{}
	}
	for _, w := range writes {
		next.writes++
		switch {
		case w.step != nil:
			// A cancel and a skip of a step are part of the step of the model
			// that ends the run or fails another step.
			if st := deref(w.state); st != "canceled" && st != "skipped" {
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
	var out []move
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
		case "running", "waiting", "completed":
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
		body, err := os.ReadFile(filepath.Join(src, name)) //nolint:gosec // a model of this repository
		if err != nil {
			return nil, tracelog.Model{}, "", fmt.Errorf("read the model: %w", err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			return nil, tracelog.Model{}, "", fmt.Errorf("copy the model: %w", err)
		}
	}
	base, err := os.ReadFile(filepath.Join(src, "PipelineRun.cfg")) //nolint:gosec // a model of this repository
	if err != nil {
		return nil, tracelog.Model{}, "", fmt.Errorf("read the configuration: %w", err)
	}
	cfgBody, err := config(string(base), pauses)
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
