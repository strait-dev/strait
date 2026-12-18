//go:build crash

package crash

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"strait/internal/testutil/tracelog"
)

// The recording of code-first workflow runs for rule 3 of the TLA+ gate of P5: every crash test of workflows
// checks its runs against specs/workflowcall. Triggers log each committed move of a workflow run and each write
// of a journal row, in the transaction that makes it, so a process killed by SIGKILL leaves the moves it
// committed and no other, and the recording goes on across every kill without the test doing anything.

// installWorkflowLog creates the log and its triggers. It lives in a schema of its own, which the application
// role cannot write; the triggers run as the owner of the database.
const installWorkflowLog = `
SELECT pg_advisory_xact_lock(hashtext('tracelog.workflow_moves'));
CREATE SCHEMA IF NOT EXISTS tracelog;
CREATE TABLE IF NOT EXISTS tracelog.workflow_moves (
    seq     bigserial PRIMARY KEY,
    tx      xid8 NOT NULL DEFAULT pg_current_xact_id(),
    run_id  text NOT NULL,
    step    text,
    state   text NOT NULL,
    claim   bigint NOT NULL,
    created boolean NOT NULL DEFAULT false
);
CREATE OR REPLACE FUNCTION tracelog.workflow_run_move() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.state IS NOT DISTINCT FROM NEW.state THEN
        RETURN NEW;
    END IF;
    INSERT INTO tracelog.workflow_moves (run_id, state, claim, created)
    VALUES (NEW.id::text, NEW.state, NEW.ready_generation, TG_OP = 'INSERT');
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION tracelog.workflow_step_move() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.state IS NOT DISTINCT FROM NEW.state THEN
        RETURN NEW;
    END IF;
    INSERT INTO tracelog.workflow_moves (run_id, step, state, claim)
    VALUES (NEW.run_id::text, NEW.branch || '/' || NEW.name || '/' || NEW.counter, NEW.state, NEW.saved_claim);
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER tracelog_workflow_run_write AFTER INSERT OR UPDATE OF state ON runs
    FOR EACH ROW WHEN (NEW.kind = 'workflow') EXECUTE FUNCTION tracelog.workflow_run_move();
CREATE OR REPLACE TRIGGER tracelog_workflow_step_write AFTER INSERT OR UPDATE OF state ON workflow_run_steps
    FOR EACH ROW EXECUTE FUNCTION tracelog.workflow_step_move();
`

// WorkflowShape is the steps of a workflow's code in the order it takes them, by name, at the top branch and
// counter 0. Wait names the one step that waits (a sleep or an event), or is empty for none. The model has one
// wait: a workflow with more waits is not checked.
type WorkflowShape struct {
	Steps []string
	Wait  string
}

// workflowHidden is the most steps of specs/workflowcall that one committed transaction can need beyond its
// own: the client takes saved results (Retrace) and runs a step (Work) before a save, hears of a wait, and a
// process dies (Crash) before the lease of its call runs out.
const workflowHidden = 4

// retracesPerLine is how many saved steps a new call takes between two lines of the recording.
const retracesPerLine = 3

// WatchWorkflows logs every move of a workflow run from now on, and checks each run of the workflows in shapes
// against specs/workflowcall when the test ends, before the stack stops. A run of another workflow is not
// checked.
func (s *Stack) WatchWorkflows(t *testing.T, shapes map[string]WorkflowShape) {
	t.Helper()
	ctx := context.Background()
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, installWorkflowLog)
		return err
	})
	if err != nil {
		t.Fatalf("install the workflow move log: %v", err)
	}
	var mark int64
	if err := s.DB.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM tracelog.workflow_moves`).Scan(&mark); err != nil {
		t.Fatalf("mark the workflow move log: %v", err)
	}
	t.Cleanup(func() { s.checkWorkflowRuns(t, mark, shapes) })
}

// The run and journal row states the move log names.
const (
	stateQueued    = "queued"
	stateRunning   = "running"
	stateWaiting   = "waiting"
	stateCompleted = "completed"
)

// The values of the model's call of one claim: not sent yet, the call of the current claim, or ended. A wait
// that no call opened yet is none as well.
const (
	callNone = "none"
	callLive = "live"
	callOver = "over"
)

// workflowMove is one logged write: of the run when step is empty, else of its journal row.
type workflowMove struct {
	tx, step, state string
	claim           int64
	created         bool
}

// loggedRun is the move log of one workflow run, in order.
type loggedRun struct {
	id, slug string
	moves    []workflowMove
}

func (s *Stack) checkWorkflowRuns(t *testing.T, mark int64, shapes map[string]WorkflowShape) {
	t.Helper()
	runs, err := s.readWorkflowMoves(context.Background(), mark)
	if err != nil {
		t.Errorf("read the workflow move log: %v", err)
		return
	}
	checked := 0
	defer func() { t.Logf("checked %d workflow runs against specs/workflowcall", checked) }()
	for _, run := range runs {
		shape, ok := shapes[run.slug]
		if !ok {
			continue
		}
		checked++
		log, model, err := workflowRecording(t.TempDir(), shape, run.moves)
		if err != nil {
			t.Errorf("workflow run %s of %s: %v", run.id, run.slug, err)
			continue
		}
		before := t.Failed()
		tracelog.Conform(t, log, model)
		if !before && t.Failed() {
			lines, _ := log.JSONLines()
			t.Logf("workflow run %s of %s does not conform to specs/workflowcall:\n%s", run.id, run.slug, lines)
		}
	}
}

// readWorkflowMoves reads the moves of every workflow run created after mark.
func (s *Stack) readWorkflowMoves(ctx context.Context, mark int64) ([]loggedRun, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT m.run_id, w.slug, m.tx::text, coalesce(m.step, ''), m.state, m.claim, m.created
		FROM tracelog.workflow_moves m
		JOIN runs r ON r.id::text = m.run_id
		JOIN workflows w ON w.id = r.definition_id
		WHERE m.run_id IN (SELECT run_id FROM tracelog.workflow_moves WHERE seq > $1 AND created)
		ORDER BY m.run_id, m.seq`, mark)
	if err != nil {
		return nil, fmt.Errorf("query the moves: %w", err)
	}
	defer rows.Close()
	var runs []loggedRun
	for rows.Next() {
		var id, slug string
		var m workflowMove
		if err := rows.Scan(&id, &slug, &m.tx, &m.step, &m.state, &m.claim, &m.created); err != nil {
			return nil, fmt.Errorf("scan a move: %w", err)
		}
		if len(runs) == 0 || runs[len(runs)-1].id != id {
			runs = append(runs, loggedRun{id: id, slug: slug})
		}
		runs[len(runs)-1].moves = append(runs[len(runs)-1].moves, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the moves: %w", err)
	}
	return runs, nil
}

// workflowRecording turns the logged moves of one run into a recording of specs/workflowcall, and writes the
// model for its shape and bounds to dir. One line is the state after one transaction. The model's claim
// numbers count the claims of the run, 1 for the first: the n-th move from queued to running is claim n, and a
// journal row names the claim of the call that saved it through the claim number of that move.
//
// The line of a claim also pins every call (call, pos, snap, used, res). The new call is at its first step with
// the journal it was sent. Every earlier call is over, stopped right after the last step it saved, or at the wait
// it opened: a call of an old claim can still run in the customer's process, but nothing it does after the next
// claim may show, since its saves are refused and its end moves nothing. So a save of an old claim after that
// line is no step of the model, and the checker does not follow each old call through every step it could still
// take, which grows past its limit on a long run. Pinning one way the hidden steps went only takes behaviours
// away: a run that conforms with the pins conforms without them.
func workflowRecording(dir string, shape WorkflowShape, moves []workflowMove) (*tracelog.Log, tracelog.Model, error) {
	if len(moves) == 0 || !moves[0].created || moves[0].step != "" || moves[0].state != stateQueued {
		return nil, tracelog.Model{}, fmt.Errorf("the first move is not the insert of a queued run: %+v", moves)
	}
	r := newRecording(shape, moves)
	for i, m := range moves[1:] {
		if err := r.apply(m); err != nil {
			return nil, tracelog.Model{}, err
		}
		// One line for each transaction: the state after its last write.
		if next := i + 2; next < len(moves) && moves[next].tx == m.tx {
			continue
		}
		r.see()
	}
	model, err := workflowModel(dir, r.n, r.waitPos, r.maxClaims)
	if err != nil {
		return nil, tracelog.Model{}, err
	}
	return &r.log, model, nil
}

// recording is what workflowRecording knows of the calls of a run: the journal, by step from 1, as the model
// writes it, the journal each call was sent, and which calls opened the wait.
type recording struct {
	steps                        []string
	n, maxClaims, claim, waitPos int
	journal                      []int
	sent                         map[int][]int
	opened                       map[int]bool
	// index is the model step of each journal row, by its branch, name and counter.
	index map[string]int
	// modelClaim is the model claim of each claim generation of the run.
	modelClaim map[int64]int
	run        string
	state      tracelog.State
	// pin is set from a claim to the end of its transaction, whose line pins every call.
	pin bool
	log tracelog.Log
}

func newRecording(shape WorkflowShape, moves []workflowMove) *recording {
	claims := 0
	for _, m := range moves {
		if m.step == "" && m.state == stateRunning {
			claims++
		}
	}
	n := len(shape.Steps)
	r := &recording{
		steps: shape.Steps, n: n,
		// Each claim may be lost to one fault, and each call may lose one more; the bounds only need to hold the run.
		maxClaims: claims + 1,
		journal:   make([]int, n+1), sent: map[int][]int{}, opened: map[int]bool{},
		index: make(map[string]int, n), modelClaim: map[int64]int{}, run: stateQueued,
	}
	for i, name := range shape.Steps {
		r.index["/"+name+"/0"] = i + 1
	}
	if shape.Wait != "" {
		r.waitPos = r.index["/"+shape.Wait+"/0"]
	}
	r.state = tracelog.State{"run": stateQueued, "claim": 0, "wait": callNone, "journal": r.journalState()}
	r.log.See(r.state)
	return r
}

// apply takes one logged write into the state.
func (r *recording) apply(m workflowMove) error {
	if m.step == "" {
		r.applyRun(m)
		return nil
	}
	if err := r.applyStep(m); err != nil {
		return err
	}
	r.state["journal"] = r.journalState()
	return nil
}

func (r *recording) applyRun(m workflowMove) {
	if m.state == stateRunning && r.run == stateQueued {
		r.claim++
		r.modelClaim[m.claim] = r.claim
		r.sent[r.claim] = slices.Clone(r.journal)
		r.state["claim"] = r.claim
		r.pin = true
	}
	r.run = m.state
	r.state["run"] = m.state
}

func (r *recording) applyStep(m workflowMove) error {
	pos, ok := r.index[m.step]
	if !ok {
		return fmt.Errorf("the journal row %s is no step of the shape %v", m.step, r.steps)
	}
	switch {
	case pos == r.waitPos && m.state == stateWaiting:
		r.state["wait"] = "open"
		r.opened[r.claim] = true
	case pos == r.waitPos && m.state == stateCompleted:
		r.state["wait"] = "resolved"
		// The model writes a resolved wait in the journal as one past the last claim.
		r.journal[pos] = r.maxClaims + 1
	case m.state == stateCompleted:
		by, ok := r.modelClaim[m.claim]
		if !ok {
			return fmt.Errorf("the step %s was saved by claim %d, which no move to running took", m.step, m.claim)
		}
		r.journal[pos] = by
	default:
		return fmt.Errorf("the journal row %s is %s, which the model has no state for", m.step, m.state)
	}
	return nil
}

// see writes the line of the transaction that ends here.
func (r *recording) see() {
	if !r.pin {
		r.log.See(maps.Clone(r.state))
		return
	}
	r.pin = false
	line := maps.Clone(r.state)
	maps.Copy(line, r.calls())
	r.log.See(line)
	// The new call takes the saved result of each step before it saves one: the same state again, once for
	// every few saved steps, gives the checker room for those steps in a few hidden ones at a time.
	saved := 0
	for _, v := range r.journal[1:] {
		if v != 0 {
			saved++
		}
	}
	for range (saved + retracesPerLine - 1) / retracesPerLine {
		r.log.See(maps.Clone(r.state))
	}
}

func (r *recording) journalState() map[string]any {
	out := make(map[string]any, r.n)
	for s := 1; s <= r.n; s++ {
		out[strconv.Itoa(s)] = r.journal[s]
	}
	return out
}

// callState is the pinned state of one call of the model.
type callState struct {
	status     string
	pos        int
	snap, used map[string]any
}

// calls is the state of every call at the claim of r.claim: the earlier ones over, each where it stopped.
func (r *recording) calls() tracelog.State {
	call, pos, snap, used, res := map[string]any{}, map[string]any{}, map[string]any{}, map[string]any{}, map[string]any{}
	for c := 1; c <= r.maxClaims; c++ {
		key := strconv.Itoa(c)
		cs := r.call(c)
		call[key], pos[key], snap[key], used[key], res[key] = cs.status, cs.pos, cs.snap, cs.used, false
	}
	return tracelog.State{"call": call, "pos": pos, "snap": snap, "used": used, "res": res}
}

// call is the state of call c at the claim of r.claim: where it is, and the journal it read and used.
func (r *recording) call(c int) callState {
	cs := callState{pos: 1, snap: make(map[string]any, r.n), used: make(map[string]any, r.n)}
	switch {
	case c < r.claim:
		cs.status, cs.pos = callOver, r.stoppedAt(c)
	case c == r.claim:
		cs.status = callLive
	default:
		cs.status = callNone
	}
	for s := 1; s <= r.n; s++ {
		key := strconv.Itoa(s)
		switch {
		case cs.status == callNone:
			cs.snap[key], cs.used[key] = 0, 0
		case cs.status == callLive:
			cs.snap[key], cs.used[key] = r.journal[s], 0
		case s < cs.pos:
			cs.snap[key], cs.used[key] = r.journal[s], r.journal[s]
		default:
			cs.snap[key], cs.used[key] = r.sent[c][s], 0
		}
	}
	return cs
}

// stoppedAt is where the earlier call c stopped: the step after the last one it saved, or the wait it opened.
func (r *recording) stoppedAt(c int) int {
	p := 1
	for s := 1; s <= r.n; s++ {
		if r.journal[s] == c {
			p = s + 1
		}
	}
	if r.opened[c] && p < r.waitPos {
		p = r.waitPos
	}
	return p
}

// workflowModel writes specs/workflowcall for a workflow of n steps whose wait is at waitPos (0 for none) to
// dir, with the bounds of one recording. The model only changes its constants Steps and WaitPos: the workflow of
// the model is three steps with the wait in the middle, and every action is written for any of them. With no
// wait, OpenWait, Suspend, Hear and Event are never enabled, as a workflow with no wait has none of them.
func workflowModel(dir string, n, waitPos, maxClaims int) (tracelog.Model, error) {
	const specs = "../../specs/workflowcall"
	body, err := os.ReadFile(filepath.Join(specs, "WorkflowCall.tla"))
	if err != nil {
		return tracelog.Model{}, fmt.Errorf("read the model: %w", err)
	}
	text := string(body)
	for _, r := range []struct{ re, to string }{
		{`(?m)^Steps == 1\.\.3$`, "Steps == 1.." + strconv.Itoa(n)},
		{`(?m)^WaitPos == 2$`, "WaitPos == " + strconv.Itoa(waitPos)},
		{`pos\[c\] > 3`, "pos[c] > " + strconv.Itoa(n)},
	} {
		re := regexp.MustCompile(r.re)
		if len(re.FindAllStringIndex(text, -1)) != 1 {
			return tracelog.Model{}, fmt.Errorf("the model changed: %q is not in it once", r.re)
		}
		text = re.ReplaceAllString(text, r.to)
	}
	fsm, err := os.ReadFile(filepath.Join(specs, "RunFSM.tla"))
	if err != nil {
		return tracelog.Model{}, fmt.Errorf("read the model: %w", err)
	}
	cfg := strings.Join([]string{
		"SPECIFICATION Spec",
		"CONSTANTS",
		"  MaxClaims = " + strconv.Itoa(maxClaims),
		"  MaxFaults = " + strconv.Itoa(2*maxClaims),
		"  MaxEmpty = 50",
		"  Pauses = 0",
		"  Cancels = FALSE",
		"  Fence = TRUE", "  LockedCheck = TRUE", "  UseWinner = TRUE", "  CheckWait = TRUE", "  PauseSaves = TRUE",
		"  CountEmpty = TRUE", "  HoldCleanup = TRUE", "  SweepPauses = TRUE", "  ScopedToken = TRUE",
		"  BadOutput = FALSE", "  RetryEnd = TRUE", "  FailRefused = TRUE",
		"INVARIANTS TypeOK NoStaleSave PauseKeepsStep ProgressSurvives CleanupAlone NoStepInCleanup SamePast NoLostWake CompleteIsWhole CleanupOnlyAtEnd PauseNotLost OutcomeKept",
		"PROPERTIES SavedStays FinalStays JournalEndsWithRun RunMovesLegal",
		"CHECK_DEADLOCK FALSE", "",
	}, "\n")
	for name, data := range map[string][]byte{"WorkflowCall.tla": []byte(text), "RunFSM.tla": fsm, "WorkflowCall.cfg": []byte(cfg)} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			return tracelog.Model{}, fmt.Errorf("write the model: %w", err)
		}
	}
	return tracelog.Model{
		Spec: filepath.Join(dir, "WorkflowCall.tla"), Config: filepath.Join(dir, "WorkflowCall.cfg"), Hidden: workflowHidden,
	}, nil
}
