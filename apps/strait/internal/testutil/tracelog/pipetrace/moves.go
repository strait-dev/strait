package pipetrace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/testutil/tracelog"
)

// WatchMoves is Watch for a test of the store, which writes the rows of a run in
// the states it needs before it calls the code: such a run does not start where
// specs/pipelinerun starts. Each run is checked from the state its first
// transaction left, and every later write must be an edge of the tables of
// specs/common: RunFSM for runs.state and runs.undo_state, StepRunFSM for
// pipeline_step_runs.status. A final run never moves.
func WatchMoves(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if err := Install(ctx, pool); err != nil {
		t.Fatal(err)
	}
	mark, err := Mark(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, run := range read(t, pool, mark) {
			CheckMoves(t, run.id, run.moves)
		}
	})
}

// movesModule is a module of the tables alone, over the steps of the run, that
// starts in the state first.
func movesModule(sh shape, first line) string {
	var b strings.Builder
	b.WriteString("---- MODULE RunMoves ----\nEXTENDS RunFSM, StepRunFSM\nVARIABLES run, undo, sr, kept\nvars == <<run, undo, sr, kept>>\n")
	quoted := make([]string, len(sh.refs))
	arms := make([]string, len(sh.refs))
	for i, ref := range sh.refs {
		quoted[i] = strconv.Quote(ref)
		arms[i] = fmt.Sprintf("%s |-> %s", strconv.Quote(ref), strconv.Quote(first.sr[ref]))
	}
	fmt.Fprintf(&b, "Steps == {%s}\n", strings.Join(quoted, ", "))
	start := "[s \\in {} |-> \"pending\"]"
	if len(arms) > 0 {
		// A function from a set of strings, written as a record would not take any ref.
		start = "[s \\in Steps |-> CASE " + caseArms(sh.refs, first.sr) + "]"
	}
	fmt.Fprintf(&b, "Init == run = %s /\\ undo = %s /\\ kept = %s /\\ sr = %s\n",
		strconv.Quote(first.run), strconv.Quote(first.undo), strings.ToUpper(strconv.FormatBool(first.kept)), start)
	b.WriteString(`MoveRun == \E t \in PipelineStates : <<run, t>> \in PipelineMoves /\ run' = t /\ UNCHANGED <<undo, sr, kept>>
MoveUndo == \E u \in UndoStates : <<undo, u>> \in UndoMoves /\ undo' = u /\ UNCHANGED <<run, sr, kept>>
MoveStep == \E s \in Steps, t \in SRStates : <<sr[s], t>> \in SRMoves /\ sr' = [sr EXCEPT ![s] = t] /\ UNCHANGED <<run, undo, kept>>
Delete == kept /\ kept' = FALSE /\ UNCHANGED <<run, undo, sr>>
Next == MoveRun \/ MoveUndo \/ MoveStep \/ Delete
Spec == Init /\ [][Next]_vars
RunMovesLegal == [][PipelineStep(run, run')]_vars
UndoMovesLegal == [][UndoStep(undo, undo')]_vars
StepMovesLegal == [][\A s \in Steps : SRStep(sr[s], sr'[s])]_vars
FinalStays == [][(run \in FinalPipelineStates) => (run' = run)]_vars
====
`)
	return b.String()
}

func caseArms(refs []string, sr map[string]string) string {
	arms := make([]string, len(refs))
	for i, ref := range refs {
		arms[i] = fmt.Sprintf("s = %s -> %s", strconv.Quote(ref), strconv.Quote(sr[ref]))
	}
	return strings.Join(arms, " [] ")
}

const movesConfig = `SPECIFICATION Spec
PROPERTIES RunMovesLegal UndoMovesLegal StepMovesLegal FinalStays
CHECK_DEADLOCK FALSE
`

// segment is the moves of the code from one state a test set up.
type segment struct {
	first line
	lines []line
}

// segments cuts the moves of a run where the test set up its state: at the
// transaction that created the run, at each insert of a step run, and at each
// write the test marked with Fixture. Each segment starts from the state that
// transaction left, and holds the transactions of the code after it.
func segments(sh shape, moves []move) []segment {
	cur := line{run: "running", undo: "none", sr: map[string]string{}, kept: true}
	for _, ref := range sh.refs {
		cur.sr[ref] = "pending"
	}
	byTx := map[string][]move{}
	last := map[string]int{}
	for i, m := range moves {
		byTx[m.tx] = append(byTx[m.tx], m)
		last[m.tx] = i
	}
	var out []segment
	var code []move
	flush := func() {
		if len(out) == 0 {
			return
		}
		lines, _ := linesFrom(out[len(out)-1].first, code, false)
		out[len(out)-1].lines = lines
		if len(lines) > 0 {
			cur = lines[len(lines)-1]
		}
		code = nil
	}
	for i, m := range moves {
		if last[m.tx] != i {
			continue
		}
		writes := byTx[m.tx]
		setup := len(out) == 0
		for _, w := range writes {
			setup = setup || w.fixture || (w.inserted && w.step != nil)
		}
		if !setup {
			code = append(code, writes...)
			continue
		}
		flush()
		cur = applyAll(cur, writes)
		cur.moves, cur.writes = 0, 0
		out = append(out, segment{first: cur})
	}
	flush()
	return out
}

// checkMoves writes the module of the tables beside one segment of a recorded
// run in dir.
func checkMoves(dir string, sh shape, seg segment) (*tracelog.Log, tracelog.Model, string, error) {
	first, rest := seg.first, seg.lines
	log := &tracelog.Log{}
	log.See(first.state())
	hidden := 0
	for _, l := range rest {
		log.See(l.state())
		hidden = max(hidden, l.writes-1)
	}
	src, err := specsDir()
	if err != nil {
		return nil, tracelog.Model{}, "", err
	}
	for _, name := range []string{"RunFSM.tla", "StepRunFSM.tla"} {
		body, err := os.ReadFile(filepath.Join(src, name)) //nolint:gosec // a model of this repository
		if err != nil {
			return nil, tracelog.Model{}, "", fmt.Errorf("read the tables: %w", err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			return nil, tracelog.Model{}, "", fmt.Errorf("copy the tables: %w", err)
		}
	}
	module := movesModule(sh, first)
	m := tracelog.Model{Spec: filepath.Join(dir, "RunMoves.tla"), Config: filepath.Join(dir, "RunMoves.cfg"), Hidden: hidden}
	if err := os.WriteFile(m.Spec, []byte(module), 0o600); err != nil {
		return nil, tracelog.Model{}, "", fmt.Errorf("write the module: %w", err)
	}
	if err := os.WriteFile(m.Config, []byte(movesConfig), 0o600); err != nil {
		return nil, tracelog.Model{}, "", fmt.Errorf("write the configuration: %w", err)
	}
	return log, m, fmt.Sprintf("%d lines against the tables of specs/common:\n%s", len(rest)+1, module), nil
}

// CheckMoves checks the logged moves of one pipeline run against the tables of
// specs/common, from each state the test set up.
func CheckMoves(t *testing.T, runID string, moves []move) {
	t.Helper()
	sh, err := shapeOf(moves)
	if err != nil {
		t.Errorf("pipeline run %s: %v", runID, err)
		return
	}
	for i, seg := range segments(sh, moves) {
		if len(seg.lines) == 0 {
			continue
		}
		log, m, about, err := checkMoves(t.TempDir(), sh, seg)
		if err != nil {
			t.Errorf("pipeline run %s: %v", runID, err)
			return
		}
		t.Logf("pipeline run %s, from the setup %d: %s", runID, i+1, about)
		tracelog.Conform(t, log, m)
	}
}
