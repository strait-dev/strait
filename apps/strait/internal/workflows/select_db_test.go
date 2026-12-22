//go:build integration || crash

package workflows_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// selectDB is a database with one project and one job for the selects of its workflow runs. A select is opened
// through the save of the call, and decided by the timers of workflow waits, as the server does it: the joined
// path of step.select (protocol.md, section 7).
type selectDB struct {
	pool    *pgxpool.Pool
	url     string
	q       *store.Queries
	project string
	jobSlug string
}

func newSelectDB(t *testing.T, name string) *selectDB {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", name)
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	s := &selectDB{pool: db.Pool, url: db.ConnStr, q: store.New(db.Pool), project: uuid.NewString()}
	require.NoError(t, s.q.CreateProject(ctx, &domain.Project{ID: s.project, OrgID: "org-" + name, Name: name}))
	id := uuid.Must(uuid.NewV7()).String()
	job := &domain.Job{
		ID: id, ProjectID: s.project, Name: "job-" + id, Slug: "slug-" + id, PayloadSchema: json.RawMessage(`{"type":"object"}`),
		EndpointURL: "https://example.com/webhook", MaxAttempts: 3, TimeoutSecs: 300, Enabled: true,
	}
	require.NoError(t, s.q.CreateJob(ctx, job))
	s.jobSlug = job.Slug
	return s
}

// run writes a workflow run that a call holds under claim 1 of attempt 1, created now.
func (s *selectDB) run(t *testing.T) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	_, err := s.pool.Exec(t.Context(), `
		WITH r AS (
			INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, queued_at, attempt, started_at,
				ready_generation)
			VALUES ($1, $2, 'workflow', $3, 'running', clock_timestamp(), now(), 1, now(), 1)
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
		VALUES ($1, $2, 1, 1, now(), interval '30 seconds')`, id, s.project, uuid.NewString())
	require.NoError(t, err)
	return id
}

// The branches the tests give a select.
const (
	labelApproved = "approved"
	labelTimeout  = "timeout"
	labelChild    = "child"
)

func eventBranch(key string) store.WorkflowWaitSpec {
	return store.WorkflowWaitSpec{Label: labelApproved, Kind: store.WorkflowWaitEvent, EventKey: key}
}

func timeoutBranch() store.WorkflowWaitSpec {
	return store.WorkflowWaitSpec{Label: labelTimeout, Kind: store.WorkflowWaitSleep, Sleep: 48 * time.Hour}
}

func (s *selectDB) childBranch() store.WorkflowWaitSpec {
	return store.WorkflowWaitSpec{Label: labelChild, Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
		Kind: store.InvokeJob, Slug: s.jobSlug, Input: json.RawMessage(`{"n":1}`),
	}}
}

// selectStep is the step select "decision" at the top level of the run, with a wait for each branch.
func selectStep(branches ...store.WorkflowWaitSpec) store.WorkflowWaitStep {
	return store.WorkflowWaitStep{
		Key: domain.StepKey("", "decision", 0), Name: "decision", Type: string(domain.StepTypeSelect), Waits: branches,
	}
}

// open saves the select as the code of a call does: met is 0 on the first save of a call, -1 after.
func (s *selectDB) open(t *testing.T, run string, met int, step store.WorkflowWaitStep) store.WorkflowSavedStep {
	t.Helper()
	answer, err := s.q.OpenWorkflowWaits(t.Context(), store.WorkflowWaitOpening{
		RunID: run, ProjectID: s.project, Attempt: 1, Claim: 1, Met: met, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{step},
	}, func(json.RawMessage, json.RawMessage) bool { return true })
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 1)
	return answer.Steps[0]
}

// send stores an event on the key for every job waiter of the project.
func (s *selectDB) send(t *testing.T, key, payload string) {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	require.NoError(t, s.q.SendKeyEvent(t.Context(), scope, &domain.KeyEvent{
		EventKey: key, Payload: json.RawMessage(payload), Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
	}))
}

// due makes the timeout branch of the run's select due now, as the clock reaching it would.
func (s *selectDB) due(t *testing.T, run string) {
	t.Helper()
	s.dueIn(t, run, store.WorkflowWaitOpen)
}

// dueIn makes the timer of the run's timeout branch due now while its wait is in state. A wait closed by the save
// of the winner keeps its timer, so the clock still reaches it later.
func (s *selectDB) dueIn(t *testing.T, run, state string) {
	t.Helper()
	tag, err := s.pool.Exec(t.Context(), `
		WITH w AS (
			UPDATE workflow_run_waits SET due_at = now() - interval '1 second'
			WHERE run_id = $1 AND label = $2 AND state = $3
			RETURNING id
		)
		UPDATE timers SET fire_at = now() - interval '1 second'
		WHERE kind = 'workflow_wait' AND subject_id IN (SELECT id::text FROM w)`, run, labelTimeout, state)
	require.NoError(t, err)
	require.Equal(t, int64(1), tag.RowsAffected(), "the timeout branch has one timer")
}

// fire fires every due timer of workflow waits, in one batch, as the timer driver does.
func (s *selectDB) fire(t *testing.T) {
	t.Helper()
	timers := workflows.NewWaitTimers(s.q, nil, nil)
	for {
		taken, err := timers.FireTaken(t.Context(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
		})
		require.NoError(t, err)
		if len(taken) == 0 {
			return
		}
	}
}

// finishChild ends the child of the run's select as its own writer ends it, which asks its parent to hear it.
func (s *selectDB) finishChild(t *testing.T, run string, to domain.RunStateName, result string) string {
	t.Helper()
	var child string
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT child_run_id::text FROM workflow_run_waits WHERE run_id = $1 AND kind = 'invoke'`, run).Scan(&child))
	finished := store.RunFields{FinishedAt: store.WriteTime(time.Now())}
	if result != "" {
		finished.Result = store.WriteValue(json.RawMessage(result))
	}
	moves := make([]store.RunMove, 0, 2)
	from := domain.RunStateRunning
	if to == domain.RunStateCanceled {
		from = domain.RunStateQueued
		finished.Error = store.WriteValue("canceled by a person")
	} else {
		moves = append(moves, store.RunMove{
			RunID: child, From: domain.RunStateQueued, To: domain.RunStateRunning,
			Fields: store.RunFields{StartedAt: store.WriteTime(time.Now())},
		})
	}
	moves = append(moves, store.RunMove{RunID: child, From: from, To: to, Fields: finished})
	for i := range moves {
		results, err := s.q.MoveRuns(store.PlatformContext(t.Context(), store.PlatformScheduler), moves[i:i+1])
		require.NoError(t, err)
		require.NoError(t, results[0], "move %s to %s", moves[i].From, moves[i].To)
	}
	return child
}

// decision reads the row of the select as a call reads the journal.
func (s *selectDB) decision(t *testing.T, run string) store.JournalRow {
	t.Helper()
	return s.decisionOf(t, run, "decision")
}

// waitStates returns the state of each wait of the run's select by label.
func (s *selectDB) waitStates(t *testing.T, run string) map[string]string {
	t.Helper()
	rows, err := s.pool.Query(t.Context(), `SELECT label, state FROM workflow_run_waits WHERE run_id = $1`, run)
	require.NoError(t, err)
	defer rows.Close()
	states := map[string]string{}
	for rows.Next() {
		var label, state string
		require.NoError(t, rows.Scan(&label, &state))
		states[label] = state
	}
	require.NoError(t, rows.Err())
	return states
}

// selectBranches numbers the branches of a select for specs/workflowselect, whose branches are 1, 2 and so on.
type selectBranches []string

func (b selectBranches) of(label string) int {
	for i, l := range b {
		if l == label {
			return i + 1
		}
	}
	panic("no branch " + label)
}

// selectRecorder starts a recording of a run for specs/workflowselect: no call yet, nothing saved.
func (b selectBranches) recorder(path string) (*wftrace.Recorder, error) {
	rows := make(map[string]any, len(b))
	for i := range b {
		rows[branchName(i+1)] = 0
	}
	start := []wftrace.Change{
		wftrace.Set("done", []any{}), wftrace.Set("rows", rows), wftrace.Set("winner", 0), wftrace.Set("calls", 0),
		wftrace.Set("live", false), wftrace.Set("seen", []any{}), wftrace.Set("chose", []any{}),
		wftrace.Set("order", 0), wftrace.Set("wrong", false),
	}
	if path == "" {
		return wftrace.New(wftrace.Vars{}, start...), nil
	}
	return wftrace.Create(path, wftrace.Vars{}, start...)
}

func branchName(i int) string { return string(rune('0' + i)) }

// selectCall is what the recording knows of the calls of one run.
type selectCall struct {
	t     *testing.T
	rec   *wftrace.Recorder
	calls int
	// done are the branches whose results are saved, by number.
	done []any
}

// call records a call that starts.
func (c *selectCall) call() {
	c.t.Helper()
	c.calls++
	require.NoError(c.t, c.rec.Record("Call", nil, wftrace.Set("calls", c.calls), wftrace.Set("live", true),
		wftrace.Set("seen", []any{}), wftrace.Set("order", 0)))
}

// suspend records a call that ends while its select waits: for the model, a call that ends without a winner.
func (c *selectCall) suspend() {
	c.t.Helper()
	require.NoError(c.t, c.rec.Record("Crash", nil, wftrace.Set("live", false)))
}

// chosen records a call that reads the saved winner: the branch reaches its step and the select returns it.
func (c *selectCall) chosen(winner int) {
	c.t.Helper()
	if !containsAny(c.done, winner) {
		c.done = append(c.done, winner)
	}
	require.NoError(c.t, c.rec.Record("Branch", []any{winner}, wftrace.SetKey("rows", branchName(winner), winner),
		wftrace.Set("done", c.done), wftrace.Set("seen", []any{winner}), wftrace.Set("order", 1)))
	require.NoError(c.t, c.rec.Record("Choose", []any{winner}, wftrace.Set("winner", winner),
		wftrace.Set("chose", []any{winner}), wftrace.Set("live", false)))
}

func containsAny(set []any, v int) bool {
	for _, x := range set {
		if x == v {
			return true
		}
	}
	return false
}

// conformSelect checks the recording against specs/workflowselect with as many branches as the select has.
func conformSelect(t *testing.T, rec *wftrace.Recorder, branches int) {
	t.Helper()
	const specs = "../../specs/workflowselect"
	dir := t.TempDir()
	body, err := os.ReadFile(filepath.Join(specs, "WorkflowSelect.tla"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "WorkflowSelect.tla"), body, 0o600))
	names := make([]string, 0, branches)
	names = append(names, "1")
	for i := 2; i <= branches; i++ {
		names = append(names, branchName(i))
	}
	set := "{" + strings.Join(names, ", ") + "}"
	config := "SPECIFICATION Spec\nCONSTANTS\n  Branches = " + set + "\n  MaxCalls = 4\n  SaveWinner = TRUE\n" +
		"  PathKeys = TRUE\nINVARIANTS TypeOK OneWinner OwnResult WinnerEnded\nCHECK_DEADLOCK FALSE\n"
	cfg := filepath.Join(dir, "WorkflowSelect.cfg")
	require.NoError(t, os.WriteFile(cfg, []byte(config), 0o600))
	tracelog.Conform(t, rec.Log(), tracelog.Model{Spec: filepath.Join(dir, "WorkflowSelect.tla"), Config: cfg})
}

// decisionOf reads the journal row of the top-level step name of a run.
func (s *selectDB) decisionOf(t *testing.T, run, name string) store.JournalRow {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	page, err := s.q.ReadWorkflowJournal(t.Context(), scope, run, uuid.Nil, 1<<20)
	require.NoError(t, err)
	key := domain.StepKey("", name, 0)
	for i := range page.Rows {
		if page.Rows[i].Key == key {
			return page.Rows[i]
		}
	}
	t.Fatalf("run %s has no row %q", run, name)
	return store.JournalRow{}
}

// waitShape is the shape of a workflow for specs/workflowwait: for each wait its kind, its time to the due time
// in the model's ticks (or Never), and the waits the code needs before it opens it, as TLA+ sets.
type waitShape struct {
	kind, dur, after []string
}

// changes is the first state of a run of the shape: queued, not created, no events, no waits.
func (s waitShape) start() []wftrace.Change {
	waits := make(map[string]any, len(s.kind))
	got := make(map[string]any, len(s.kind))
	for i := range s.kind {
		key := branchName(i + 1)
		waits[key], got[key] = "none", 0
	}
	return []wftrace.Change{
		wftrace.Run("queued"), wftrace.Set("created", false), wftrace.Set("log", []any{}),
		wftrace.Set("wait", waits), wftrace.Set("got", got),
	}
}

// create starts a recording of a run of the shape in a file, which a killed process keeps.
func (s waitShape) create(path string) (*wftrace.Recorder, error) {
	return wftrace.Create(path, wftrace.Vars{}, s.start()...)
}

// conform checks the recording against specs/workflowwait with the shape in place of its own. The model splits
// the opening of a wait into three steps, and hides the start and the end of a child, so a line may follow up to
// six steps it does not name.
func (s waitShape) conform(t *testing.T, rec *wftrace.Recorder) {
	t.Helper()
	const specs = "../../specs/workflowwait"
	dir := t.TempDir()
	for _, name := range []string{"WorkflowWait.tla", "RunFSM.tla"} {
		body, err := os.ReadFile(filepath.Join(specs, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), body, 0o600))
	}
	quoted := make([]string, len(s.kind))
	for i, k := range s.kind {
		quoted[i] = `"` + k + `"`
	}
	module := "---- MODULE WaitShape ----\nEXTENDS WorkflowWait\n" +
		"KindShape == <<" + strings.Join(quoted, ", ") + ">>\n" +
		"DurShape == <<" + strings.Join(s.dur, ", ") + ">>\n" +
		"AfterShape == <<" + strings.Join(s.after, ", ") + ">>\n====\n"
	spec := filepath.Join(dir, "WaitShape.tla")
	require.NoError(t, os.WriteFile(spec, []byte(module), 0o600))
	base, err := os.ReadFile(filepath.Join(specs, "WorkflowWait.cfg"))
	require.NoError(t, err)
	config := strings.NewReplacer("Kind <- KindEvents", "Kind <- KindShape", "Dur <- DurEvents", "Dur <- DurShape",
		"After <- AfterSeq", "After <- AfterShape").Replace(string(base))
	require.Contains(t, config, "Kind <- KindShape", "the configuration of specs/workflowwait changed its shape")
	cfg := filepath.Join(dir, "WaitShape.cfg")
	require.NoError(t, os.WriteFile(cfg, []byte(config), 0o600))
	tracelog.Conform(t, rec.Log(), tracelog.Model{Spec: spec, Config: cfg, Hidden: 6})
}

// otherLabel is the branch of a select of two that is not label.
func otherLabel(branches selectBranches, label string) string {
	for _, l := range branches {
		if l != label {
			return l
		}
	}
	return ""
}
