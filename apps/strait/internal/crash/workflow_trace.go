//go:build crash

package crash

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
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

// workflowMove is one logged write: of the run when step is empty, else of its journal row.
type workflowMove struct {
	tx, step, state string
	claim           int64
	created         bool
}

func (s *Stack) checkWorkflowRuns(t *testing.T, mark int64, shapes map[string]WorkflowShape) {
	t.Helper()
	ctx := context.Background()
	rows, err := s.DB.Query(ctx, `
		SELECT m.run_id, w.slug, m.tx::text, coalesce(m.step, ''), m.state, m.claim, m.created
		FROM tracelog.workflow_moves m
		JOIN runs r ON r.id::text = m.run_id
		JOIN workflows w ON w.id = r.definition_id
		WHERE m.run_id IN (SELECT run_id FROM tracelog.workflow_moves WHERE seq > $1 AND created)
		ORDER BY m.run_id, m.seq`, mark)
	if err != nil {
		t.Errorf("read the workflow move log: %v", err)
		return
	}
	type logged struct {
		id, slug string
		moves    []workflowMove
	}
	var runs []logged
	for rows.Next() {
		var id, slug string
		var m workflowMove
		if err := rows.Scan(&id, &slug, &m.tx, &m.step, &m.state, &m.claim, &m.created); err != nil {
			t.Errorf("read the workflow move log: %v", err)
			rows.Close()
			return
		}
		if len(runs) == 0 || runs[len(runs)-1].id != id {
			runs = append(runs, logged{id: id, slug: slug})
		}
		runs[len(runs)-1].moves = append(runs[len(runs)-1].moves, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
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
		rec, model, err := workflowRecording(t.TempDir(), shape, run.moves)
		if err != nil {
			t.Errorf("workflow run %s of %s: %v", run.id, run.slug, err)
			continue
		}
		before := t.Failed()
		tracelog.Conform(t, rec.Log(), model)
		if !before && t.Failed() {
			lines, _ := rec.Log().JSONLines()
			t.Logf("workflow run %s of %s does not conform to specs/workflowcall:\n%s", run.id, run.slug, lines)
		}
	}
}

// workflowRecording turns the logged moves of one run into a recording of specs/workflowcall, and writes the
// model for its shape and bounds to dir. One line is the state after one transaction. The model's claim
// numbers count the claims of the run, 1 for the first: the n-th move from queued to running is claim n, and a
// journal row names the claim of the call that saved it through the claim number of that move.
func workflowRecording(dir string, shape WorkflowShape, moves []workflowMove) (*wftrace.Recorder, tracelog.Model, error) {
	if len(moves) == 0 || !moves[0].created || moves[0].step != "" || moves[0].state != "queued" {
		return nil, tracelog.Model{}, fmt.Errorf("the first move is not the insert of a queued run: %+v", moves)
	}
	claims := 0
	for _, m := range moves {
		if m.step == "" && m.state == "running" {
			claims++
		}
	}
	// Each claim may be lost to one fault, and each call may lose one more; the bounds only need to hold the run.
	maxClaims := claims + 1
	resolved := maxClaims + 1
	index := make(map[string]int, len(shape.Steps))
	for i, name := range shape.Steps {
		index["/"+name+"/0"] = i + 1
	}
	waitPos := 0
	if shape.Wait != "" {
		waitPos = index["/"+shape.Wait+"/0"]
	}
	start := []wftrace.Change{wftrace.Run("queued"), wftrace.Set("claim", 0), wftrace.Set("wait", "none")}
	for i := range shape.Steps {
		start = append(start, wftrace.Step(strconv.Itoa(i+1), 0))
	}
	rec := wftrace.New(wftrace.Vars{}, start...)

	modelClaim := map[int64]int{}
	state, claim := "queued", 0
	var changes []wftrace.Change
	for i, m := range moves[1:] {
		switch {
		case m.step == "":
			if m.state == "running" && state == "queued" {
				claim++
				modelClaim[m.claim] = claim
				changes = append(changes, wftrace.Set("claim", claim))
			}
			state = m.state
			changes = append(changes, wftrace.Run(m.state))
		default:
			pos, ok := index[m.step]
			if !ok {
				return nil, tracelog.Model{}, fmt.Errorf("the journal row %s is no step of the shape %v", m.step, shape.Steps)
			}
			key := strconv.Itoa(pos)
			switch {
			case pos == waitPos && m.state == "waiting":
				changes = append(changes, wftrace.Set("wait", "open"))
			case pos == waitPos && m.state == "completed":
				changes = append(changes, wftrace.Set("wait", "resolved"), wftrace.Step(key, resolved))
			case m.state == "completed":
				by, ok := modelClaim[m.claim]
				if !ok {
					return nil, tracelog.Model{}, fmt.Errorf("the step %s was saved by claim %d, which no move to running took", m.step, m.claim)
				}
				changes = append(changes, wftrace.Step(key, by))
			default:
				return nil, tracelog.Model{}, fmt.Errorf("the journal row %s is %s, which the model has no state for", m.step, m.state)
			}
		}
		// One line for each transaction: the state after its last write.
		if last := i+2 == len(moves); last || moves[i+2].tx != m.tx {
			if err := rec.See(changes...); err != nil {
				return nil, tracelog.Model{}, err
			}
			changes = nil
		}
	}
	model, err := workflowModel(dir, len(shape.Steps), waitPos, maxClaims)
	if err != nil {
		return nil, tracelog.Model{}, err
	}
	return rec, model, nil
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
		"INVARIANTS TypeOK NoStaleSave PauseKeepsStep ProgressSurvives CleanupAlone NoStepInCleanup SamePast NoLostWake CompleteIsWhole CleanupOnlyAtEnd PauseNotLost",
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
