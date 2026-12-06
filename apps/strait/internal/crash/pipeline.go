//go:build crash

package crash

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"strait/internal/domain"

	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/pool"
)

// Pipeline step refs. Every pipeline the harness creates has the same shape:
//
//	prepare -> branch-taken   -> approve (approval) -> finish
//	        -> branch-skipped
//
// branch-taken runs when prepare completed and branch-skipped only when it
// failed, so a finished run has one branch skipped by its condition. With
// PipelineSpec.Approval false, finish depends on branch-taken directly.
const (
	StepPrepare       = "prepare"
	StepBranchTaken   = "branch-taken"
	StepBranchSkipped = "branch-skipped"
	StepApprove       = "approve"
	StepFinish        = "finish"
)

// PipelineApprover is the actor the harness approves approval steps as. The
// approval step lists it as its only approver.
const PipelineApprover = "crash-approver"

// pipelineKeyField is the payload field that carries the trigger key. Step
// job runs inherit the pipeline payload, so the key must not sit in the "key"
// field that Stack.Runs reads as a job run's trigger key.
const pipelineKeyField = "pipeline_key"

// PipelineSpec describes a pipeline the harness creates.
type PipelineSpec struct {
	Name string
	// Approval adds the approval step between branch-taken and finish.
	Approval bool
	// EndpointURL is where every job step calls. The default is the stack's
	// fake endpoint; pass CallTap.URL() to see calls while they are in flight.
	EndpointURL string
	// MaxAttempts bounds attempts per step job run. The default is 10.
	MaxAttempts int
}

// Pipeline is a pipeline the harness created: today's workflow, with one job
// per job step.
type Pipeline struct {
	ID string
	// JobSteps are the refs of the steps that call the endpoint, in order.
	JobSteps []string
	// Approval reports whether the pipeline has the approval step.
	Approval bool
}

// CreatePipeline creates a job for each job step and the pipeline that ties
// them together, and returns the pipeline.
func (s *Stack) CreatePipeline(ctx context.Context, spec PipelineSpec) (Pipeline, error) {
	if spec.EndpointURL == "" {
		spec.EndpointURL = s.Endpoint.URL()
	}
	if spec.MaxAttempts == 0 {
		spec.MaxAttempts = 10
	}
	if err := s.ensureProject(ctx); err != nil {
		return Pipeline{}, err
	}
	jobs := make(map[string]string, 4)
	for _, ref := range []string{StepPrepare, StepBranchTaken, StepBranchSkipped, StepFinish} {
		id, err := s.createPipelineJob(ctx, spec.Name+"-"+ref, spec.EndpointURL, spec.MaxAttempts)
		if err != nil {
			return Pipeline{}, err
		}
		jobs[ref] = id
	}
	finishDeps := []string{StepBranchTaken}
	steps := []map[string]any{
		{"step_ref": StepPrepare, "job_id": jobs[StepPrepare]},
		{
			"step_ref": StepBranchTaken, "job_id": jobs[StepBranchTaken], "depends_on": []string{StepPrepare},
			"condition": map[string]any{"type": "step_status", "step_ref": StepPrepare, "status": string(domain.StepCompleted)},
		},
		{
			"step_ref": StepBranchSkipped, "job_id": jobs[StepBranchSkipped], "depends_on": []string{StepPrepare},
			"condition": map[string]any{"type": "step_status", "step_ref": StepPrepare, "status": string(domain.StepFailed)},
		},
	}
	if spec.Approval {
		steps = append(steps, map[string]any{
			"step_ref": StepApprove, "step_type": string(domain.WorkflowStepTypeApproval), "depends_on": []string{StepBranchTaken},
			"approval_approvers": []string{PipelineApprover}, "approval_timeout_secs": 3600,
		})
		finishDeps = []string{StepApprove}
	}
	steps = append(steps, map[string]any{"step_ref": StepFinish, "job_id": jobs[StepFinish], "depends_on": finishDeps})

	body := map[string]any{
		"project_id": s.projectID,
		"name":       spec.Name,
		"slug":       spec.Name,
		"steps":      steps,
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.postAs(ctx, "/v1/workflows/", "", "", body, &out)
	if err != nil {
		return Pipeline{}, fmt.Errorf("create pipeline %s: %w", spec.Name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return Pipeline{}, fmt.Errorf("create pipeline %s: status %d", spec.Name, status)
	}
	return Pipeline{
		ID:       out.ID,
		JobSteps: []string{StepPrepare, StepBranchTaken, StepFinish},
		Approval: spec.Approval,
	}, nil
}

// ensureProject creates the stack's project row. A job runs without one, but
// the pipeline engine refuses to start a run in a project that has no active
// row. Creating it again is a no-op.
func (s *Stack) ensureProject(ctx context.Context) error {
	body := map[string]any{"id": s.projectID, "org_id": "org-" + s.projectID, "name": s.projectID}
	status, err := s.postAs(ctx, "/v1/projects/", "", "", body, nil)
	if err != nil {
		return fmt.Errorf("create project %s: %w", s.projectID, err)
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return fmt.Errorf("create project %s: status %d", s.projectID, status)
	}
	return nil
}

func (s *Stack) createPipelineJob(ctx context.Context, name, endpointURL string, maxAttempts int) (string, error) {
	body := map[string]any{
		"project_id":        s.projectID,
		"name":              name,
		"slug":              name,
		"endpoint_url":      endpointURL,
		"max_attempts":      maxAttempts,
		"timeout_secs":      30,
		"retry_strategy":    "fixed",
		"retry_delays_secs": []int{1},
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.postAs(ctx, "/v1/jobs/", "", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create pipeline job %s: %w", name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create pipeline job %s: status %d", name, status)
	}
	return out.ID, nil
}

// TriggerPipeline triggers one pipeline run with an idempotency key and
// returns the run ID. Like TriggerRun it retries with the same key across API
// restarts until ctx ends, so a lost response never makes a second run.
func (s *Stack) TriggerPipeline(ctx context.Context, pipelineID, key string) (string, error) {
	body := map[string]any{
		"project_id": s.projectID,
		"payload":    map[string]any{pipelineKeyField: key},
	}
	return retryPost(ctx, func() (string, int, error) {
		var out struct {
			ID string `json:"id"`
		}
		status, err := s.postAs(ctx, "/v1/workflows/"+pipelineID+"/trigger", key, "", body, &out)
		return out.ID, status, err
	}, fmt.Sprintf("trigger pipeline %s with key %s", pipelineID, key))
}

// ApproveStep approves the approval step of one pipeline run as
// PipelineApprover. It makes one call and does not retry.
func (s *Stack) ApproveStep(ctx context.Context, pipelineRunID, stepRef string) error {
	status, err := s.postAs(ctx, "/v1/workflow-runs/"+pipelineRunID+"/steps/"+stepRef+"/approve", "", PipelineApprover, map[string]any{}, nil)
	if err != nil {
		return fmt.Errorf("approve %s of pipeline run %s: %w", stepRef, pipelineRunID, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("approve %s of pipeline run %s: status %d", stepRef, pipelineRunID, status)
	}
	return nil
}

func retryPost(ctx context.Context, call func() (string, int, error), what string) (string, error) {
	backoff := 50 * time.Millisecond
	for {
		id, status, err := call()
		if err == nil && (status == http.StatusCreated || status == http.StatusOK) && id != "" {
			return id, nil
		}
		if err == nil {
			err = fmt.Errorf("status %d", status)
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("%s: %w (last error: %w)", what, ctx.Err(), err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Second)
	}
}

// postAs is post with an optional actor. The internal management secret
// trusts X-Actor-Id, which the approve route needs as the approver.
func (s *Stack) postAs(ctx context.Context, path, idempotencyKey, actor string, body, out any) (int, error) {
	p := s.apiProcess()
	if p == nil {
		return 0, ErrNoAPI
	}
	data, err := json.Marshal(body)
	if err != nil {
		return 0, fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL()+path, bytes.NewReader(data))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", s.internalSecret)
	req.Header.Set("X-Project-Id", s.projectID)
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	if actor != "" {
		req.Header.Set("X-Actor-Id", actor)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("post %s: %w", path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("post %s: status %d: %s", path, resp.StatusCode, bytes.TrimSpace(raw))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

// Approver approves every approval step that waits, in the background, until
// Stop. A failed approve call (the API is down, the run moved on) is retried
// on the next tick.
type Approver struct {
	cancel context.CancelFunc
	wg     conc.WaitGroup

	mu       sync.Mutex
	approved map[string]bool
	calls    int
}

// StartApprover polls the stack database every interval (200 ms when zero)
// for approval steps that wait with a pending approval row and approves each
// one. A step run that has not started also shows waiting, so the row is the
// signal that the approval is open.
func (s *Stack) StartApprover(ctx context.Context, interval time.Duration) *Approver {
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	actx, cancel := context.WithCancel(ctx)
	a := &Approver{cancel: cancel, approved: make(map[string]bool)}
	a.wg.Go(func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-actx.Done():
				return
			case <-tick.C:
			}
			ids, err := s.waitingApprovals(actx)
			if err != nil {
				continue
			}
			for _, id := range ids {
				cctx, ccancel := context.WithTimeout(actx, 5*time.Second)
				err := s.ApproveStep(cctx, id, StepApprove)
				ccancel()
				a.mu.Lock()
				a.calls++
				if err == nil {
					a.approved[id] = true
				}
				a.mu.Unlock()
			}
		}
	})
	return a
}

// Stop ends the approver and returns how many pipeline runs it approved and
// how many approve calls it made.
func (a *Approver) Stop() (approved, calls int) {
	a.cancel()
	a.wg.Wait()
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.approved), a.calls
}

func (s *Stack) waitingApprovals(ctx context.Context) ([]string, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT sr.workflow_run_id
		FROM workflow_step_runs sr
		JOIN workflow_runs wr ON wr.id = sr.workflow_run_id
		JOIN workflow_step_approvals a ON a.workflow_step_run_id = sr.id
		WHERE wr.project_id = $1 AND sr.step_ref = $2 AND sr.status = $3 AND a.status = $4`,
		s.projectID, StepApprove, string(domain.StepWaiting), string(domain.ApprovalStatusPending))
	if err != nil {
		return nil, fmt.Errorf("read waiting approvals: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan waiting approval: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read waiting approvals: %w", err)
	}
	return out, nil
}

// PipelineLoadConfig describes a steady trigger load on one pipeline.
type PipelineLoadConfig struct {
	PipelineID string
	// Rate is how many pipeline runs per second are triggered. The default
	// is 2.
	Rate int
	// Concurrency bounds triggers in flight. The default is 8.
	Concurrency int
	// TriggerTimeout bounds one trigger, retries included. The default is
	// 60 s.
	TriggerTimeout time.Duration
	// KeyPrefix starts every trigger key. The default is "pipeline".
	KeyPrefix string
}

// PipelineLoad triggers pipeline runs at a steady rate until Stop.
type PipelineLoad struct {
	cancel context.CancelFunc
	ticker conc.WaitGroup
	sent   *pool.Pool

	mu       sync.Mutex
	accepted map[string]string
	failed   map[string]error
}

// StartPipelineLoad starts triggering pipeline runs in the background. Each
// trigger has its own key and retries with that key until it gets a run ID.
func (s *Stack) StartPipelineLoad(ctx context.Context, cfg PipelineLoadConfig) *PipelineLoad {
	if cfg.Rate <= 0 {
		cfg.Rate = 2
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 8
	}
	if cfg.TriggerTimeout <= 0 {
		cfg.TriggerTimeout = 60 * time.Second
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "pipeline"
	}
	tickCtx, cancel := context.WithCancel(ctx)
	l := &PipelineLoad{
		cancel:   cancel,
		sent:     pool.New().WithMaxGoroutines(cfg.Concurrency),
		accepted: make(map[string]string),
		failed:   make(map[string]error),
	}
	l.ticker.Go(func() {
		tick := time.NewTicker(time.Second / time.Duration(cfg.Rate))
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-tickCtx.Done():
				return
			case <-tick.C:
			}
			key := fmt.Sprintf("%s-%06d", cfg.KeyPrefix, i)
			l.sent.Go(func() {
				// Triggers keep going after Stop so no accepted run is dropped.
				tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.TriggerTimeout)
				defer tcancel()
				runID, err := s.TriggerPipeline(tctx, cfg.PipelineID, key)
				l.mu.Lock()
				defer l.mu.Unlock()
				if err != nil {
					l.failed[key] = err
					return
				}
				l.accepted[key] = runID
			})
		}
	})
	return l
}

// Stop ends the load, waits for triggers in flight, and returns each
// accepted key with its pipeline run ID, plus each key that never got one.
func (l *PipelineLoad) Stop() (accepted map[string]string, failed map[string]error) {
	l.cancel()
	l.ticker.Wait()
	l.sent.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.accepted), maps.Clone(l.failed)
}

// StepRunState is one pipeline step run as the invariant checker sees it.
type StepRunState struct {
	ID     string
	Ref    string
	Status domain.StepRunStatus
	// JobRunID is the job run the step run points at; empty for an approval
	// step or a step that never started.
	JobRunID string
	// JobRunStatus is that job run's state, empty when there is none.
	JobRunStatus domain.RunStatus
	// JobRunAttempt is that job run's attempt.
	JobRunAttempt int
	// JobRuns counts every job run created for this step run. More than one
	// means the step was started twice.
	JobRuns int
	// Approval is the status of the step's approval row, empty when none.
	Approval string
	Output   string
	Error    string
}

// PipelineRunState is one pipeline run with its step runs.
type PipelineRunState struct {
	ID         string
	TriggerKey string
	Status     domain.WorkflowRunStatus
	Error      string
	FinishedAt time.Time
	// Steps maps step ref to its step run.
	Steps map[string]StepRunState
}

// PipelineRuns reads every pipeline run of the stack's project with its step
// runs, their job runs, and their approvals.
func (s *Stack) PipelineRuns(ctx context.Context) ([]PipelineRunState, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT wr.id, wr.status, COALESCE(wr.payload->>'`+pipelineKeyField+`', ''), COALESCE(wr.error, ''),
		       COALESCE(wr.finished_at, 'epoch'::timestamptz)
		FROM workflow_runs wr
		WHERE wr.project_id = $1`, s.projectID)
	if err != nil {
		return nil, fmt.Errorf("read pipeline runs: %w", err)
	}
	byID := make(map[string]*PipelineRunState)
	var order []string
	for rows.Next() {
		var r PipelineRunState
		var status string
		if err := rows.Scan(&r.ID, &status, &r.TriggerKey, &r.Error, &r.FinishedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan pipeline run: %w", err)
		}
		r.Status = domain.WorkflowRunStatus(status)
		r.Steps = make(map[string]StepRunState)
		byID[r.ID] = &r
		order = append(order, r.ID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pipeline runs: %w", err)
	}

	srows, err := s.DB.Query(ctx, `
		SELECT sr.id, sr.workflow_run_id, sr.step_ref, sr.status, COALESCE(sr.job_run_id, ''),
		       COALESCE(rs.status, ''), COALESCE(rs.attempt, 0),
		       (SELECT count(*) FROM job_runs j WHERE j.project_id = $1 AND j.workflow_step_run_id = sr.id),
		       COALESCE(a.status, ''), COALESCE(sr.output::text, ''), COALESCE(sr.error, '')
		FROM workflow_step_runs sr
		JOIN workflow_runs wr ON wr.id = sr.workflow_run_id
		LEFT JOIN job_run_read_state rs ON rs.run_id = sr.job_run_id
		LEFT JOIN workflow_step_approvals a ON a.workflow_step_run_id = sr.id
		WHERE wr.project_id = $1`, s.projectID)
	if err != nil {
		return nil, fmt.Errorf("read pipeline step runs: %w", err)
	}
	defer srows.Close()
	for srows.Next() {
		var st StepRunState
		var runID, status, jobStatus string
		if err := srows.Scan(&st.ID, &runID, &st.Ref, &status, &st.JobRunID, &jobStatus, &st.JobRunAttempt,
			&st.JobRuns, &st.Approval, &st.Output, &st.Error); err != nil {
			return nil, fmt.Errorf("scan pipeline step run: %w", err)
		}
		st.Status = domain.StepRunStatus(status)
		st.JobRunStatus = domain.RunStatus(jobStatus)
		if r, ok := byID[runID]; ok {
			r.Steps[st.Ref] = st
		}
	}
	if err := srows.Err(); err != nil {
		return nil, fmt.Errorf("read pipeline step runs: %w", err)
	}
	out := make([]PipelineRunState, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

// PipelineRun reads one pipeline run, or returns false when it has no row.
func (s *Stack) PipelineRun(ctx context.Context, id string) (PipelineRunState, bool, error) {
	runs, err := s.PipelineRuns(ctx)
	if err != nil {
		return PipelineRunState{}, false, err
	}
	for _, r := range runs {
		if r.ID == id {
			return r, true, nil
		}
	}
	return PipelineRunState{}, false, nil
}

// PipelineReport is what the invariant checker found for every pipeline run
// of the stack's project and every job run its steps made.
type PipelineReport struct {
	// Accepted is how many pipeline runs a trigger response returned.
	Accepted int
	// Created is how many pipeline run rows the project has.
	Created int
	// Finished is how many pipeline runs reached a terminal state.
	Finished int
	// ByStatus counts pipeline runs per state.
	ByStatus map[domain.WorkflowRunStatus]int
	// Missing lists accepted pipeline run IDs that have no row.
	Missing []string
	// NotFinished lists pipeline runs that never reached a terminal state.
	NotFinished []string
	// NotCompleted lists pipeline runs that finished in another state than
	// completed. The fake endpoint succeeds within the attempt budget, so
	// every run should complete.
	NotCompleted []string
	// DuplicateTriggers lists trigger keys that created more than one
	// pipeline run.
	DuplicateTriggers map[string]int
	// WrongSteps lists completed pipeline runs whose step runs do not match
	// the pipeline's shape: a job step not completed, the branch not skipped
	// by its condition, the approval not approved once.
	WrongSteps []string
	// RepeatedStepStarts counts job runs beyond the first per step run: a
	// step started twice.
	RepeatedStepStarts map[string]int
	// StepJobMismatch lists step runs whose state disagrees with their job
	// run: the step completed while its job run did not, or the reverse.
	StepJobMismatch []string
	// ApprovalWithoutRow lists unfinished pipeline runs whose approval step
	// should be open (branch-taken completed) but has no approval row, so no
	// approve call can release it.
	ApprovalWithoutRow []string
	// Jobs is the job run report for every job run of the project.
	Jobs Report
	// RecoveryTime is how long WaitPipelinesFinished waited.
	RecoveryTime time.Duration
}

// Lost reports pipeline runs that were accepted or created and never
// finished.
func (r PipelineReport) Lost() int { return len(r.Missing) + len(r.NotFinished) }

// Problems lists every broken invariant in plain words, pipeline runs first
// and then the job runs their steps made. Empty means every pipeline run
// completed with each step started once, saved once, and one effect per call
// key.
func (r PipelineReport) Problems() []string {
	var out []string
	if len(r.Missing) > 0 {
		out = append(out, fmt.Sprintf("%d accepted pipeline runs have no row (lost): %v", len(r.Missing), head(r.Missing)))
	}
	if len(r.NotFinished) > 0 {
		out = append(out, fmt.Sprintf("%d pipeline runs did not finish: %v", len(r.NotFinished), head(r.NotFinished)))
	}
	if len(r.NotCompleted) > 0 {
		out = append(out, fmt.Sprintf("%d pipeline runs finished without completing: %v", len(r.NotCompleted), head(r.NotCompleted)))
	}
	if len(r.DuplicateTriggers) > 0 {
		out = append(out, fmt.Sprintf("%d pipeline trigger keys created more than one run: %v", len(r.DuplicateTriggers), r.DuplicateTriggers))
	}
	if len(r.WrongSteps) > 0 {
		out = append(out, fmt.Sprintf("%d completed pipeline runs have wrong step runs: %v", len(r.WrongSteps), head(r.WrongSteps)))
	}
	if len(r.RepeatedStepStarts) > 0 {
		out = append(out, fmt.Sprintf("%d step runs started more than one job run: %v", len(r.RepeatedStepStarts), r.RepeatedStepStarts))
	}
	if len(r.StepJobMismatch) > 0 {
		out = append(out, fmt.Sprintf("%d step runs disagree with their job run: %v", len(r.StepJobMismatch), head(r.StepJobMismatch)))
	}
	if len(r.ApprovalWithoutRow) > 0 {
		out = append(out, fmt.Sprintf("%d pipeline runs wait on an approval step that has no approval row: %v", len(r.ApprovalWithoutRow), head(r.ApprovalWithoutRow)))
	}
	for _, p := range r.Jobs.Problems() {
		out = append(out, "job runs: "+p)
	}
	return out
}

// String is a one-paragraph summary for test logs and the coverage notes.
func (r PipelineReport) String() string {
	statuses := slices.Sorted(maps.Keys(r.ByStatus))
	parts := make([]string, 0, len(statuses))
	for _, s := range statuses {
		parts = append(parts, fmt.Sprintf("%s=%d", s, r.ByStatus[s]))
	}
	return fmt.Sprintf("pipelines: accepted=%d created=%d finished=%d lost=%d [%s] repeated_step_starts=%d recovery=%s; job runs: %s",
		r.Accepted, r.Created, r.Finished, r.Lost(), strings.Join(parts, " "), len(r.RepeatedStepStarts),
		r.RecoveryTime.Round(time.Millisecond), r.Jobs)
}

// WaitPipelinesFinished polls until every pipeline run and every job run of
// the project is terminal or timeout passes, then checks the invariants.
// accepted maps each pipeline trigger key to the run ID the trigger returned.
func (s *Stack) WaitPipelinesFinished(ctx context.Context, accepted map[string]string, timeout time.Duration) (PipelineReport, error) {
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		pipes, perr := s.PipelineRuns(ctx)
		runs, rerr := s.Runs(ctx)
		if err := firstErr(perr, rerr); err != nil {
			if time.Now().After(deadline) {
				return PipelineReport{}, err
			}
			if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
				return PipelineReport{}, err
			}
			continue
		}
		allDone := true
		for _, p := range pipes {
			if !p.Status.IsTerminal() {
				allDone = false
				break
			}
		}
		for _, r := range runs {
			if !allDone {
				break
			}
			if !r.Status.IsTerminal() {
				allDone = false
			}
		}
		if allDone || time.Now().After(deadline) {
			rep := s.checkPipelines(pipes, accepted)
			rep.Jobs = s.check(runs, nil)
			rep.RecoveryTime = time.Since(start)
			rep.Jobs.RecoveryTime = rep.RecoveryTime
			return rep, nil
		}
		if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
			return PipelineReport{}, err
		}
	}
}

func (s *Stack) checkPipelines(pipes []PipelineRunState, accepted map[string]string) PipelineReport {
	rep := PipelineReport{
		Accepted:           len(accepted),
		Created:            len(pipes),
		ByStatus:           make(map[domain.WorkflowRunStatus]int),
		DuplicateTriggers:  make(map[string]int),
		RepeatedStepStarts: make(map[string]int),
	}
	byID := make(map[string]bool, len(pipes))
	perTrigger := make(map[string]int)
	for _, p := range pipes {
		byID[p.ID] = true
		rep.ByStatus[p.Status]++
		if p.TriggerKey != "" {
			perTrigger[p.TriggerKey]++
		}
		if !p.Status.IsTerminal() {
			rep.NotFinished = append(rep.NotFinished, fmt.Sprintf("%s=%s (%s)", p.ID, p.Status, stepSummary(p)))
			if st, ok := p.Steps[StepApprove]; ok && st.Approval == "" && p.Steps[StepBranchTaken].Status == domain.StepCompleted {
				rep.ApprovalWithoutRow = append(rep.ApprovalWithoutRow, p.ID)
			}
			continue
		}
		rep.Finished++
		if p.Status != domain.WfStatusCompleted {
			rep.NotCompleted = append(rep.NotCompleted, fmt.Sprintf("%s=%s (%s)", p.ID, p.Status, p.Error))
			continue
		}
		if wrong := wrongSteps(p); wrong != "" {
			rep.WrongSteps = append(rep.WrongSteps, p.ID+": "+wrong)
		}
	}
	for _, p := range pipes {
		for _, st := range p.Steps {
			if st.JobRuns > 1 {
				rep.RepeatedStepStarts[st.ID] = st.JobRuns - 1
			}
			if st.JobRunID == "" {
				continue
			}
			stepDone := st.Status == domain.StepCompleted
			jobDone := st.JobRunStatus == domain.StatusCompleted
			if stepDone != jobDone && st.JobRunStatus.IsTerminal() {
				rep.StepJobMismatch = append(rep.StepJobMismatch, fmt.Sprintf("%s/%s step=%s job=%s", p.ID, st.Ref, st.Status, st.JobRunStatus))
			}
		}
	}
	for key, n := range perTrigger {
		if n > 1 {
			rep.DuplicateTriggers[key] = n
		}
	}
	for _, id := range accepted {
		if !byID[id] {
			rep.Missing = append(rep.Missing, id)
		}
	}
	sort.Strings(rep.Missing)
	sort.Strings(rep.NotFinished)
	sort.Strings(rep.NotCompleted)
	sort.Strings(rep.WrongSteps)
	sort.Strings(rep.StepJobMismatch)
	sort.Strings(rep.ApprovalWithoutRow)
	return rep
}

// stepSummary lists each step's state in step order, with its job run state
// and approval when it has one, for the report on unfinished runs.
func stepSummary(p PipelineRunState) string {
	parts := make([]string, 0, len(p.Steps))
	for _, ref := range []string{StepPrepare, StepBranchTaken, StepBranchSkipped, StepApprove, StepFinish} {
		st, ok := p.Steps[ref]
		if !ok {
			continue
		}
		part := fmt.Sprintf("%s=%s", ref, st.Status)
		if st.JobRunStatus != "" {
			part += "/job=" + string(st.JobRunStatus)
		}
		if st.Approval != "" {
			part += "/approval=" + st.Approval
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, " ")
}

// wrongSteps describes how a completed pipeline run's steps differ from the
// pipeline's shape, or returns "" when they match.
func wrongSteps(p PipelineRunState) string {
	var wrong []string
	for _, ref := range []string{StepPrepare, StepBranchTaken, StepFinish} {
		st, ok := p.Steps[ref]
		switch {
		case !ok:
			wrong = append(wrong, ref+" has no step run")
		case st.Status != domain.StepCompleted:
			wrong = append(wrong, fmt.Sprintf("%s=%s", ref, st.Status))
		}
	}
	if st, ok := p.Steps[StepBranchSkipped]; !ok || st.Status != domain.StepSkipped {
		wrong = append(wrong, fmt.Sprintf("%s=%s, want skipped", StepBranchSkipped, st.Status))
	}
	if st, ok := p.Steps[StepApprove]; ok && (st.Status != domain.StepCompleted || st.Approval != string(domain.ApprovalStatusApproved)) {
		wrong = append(wrong, fmt.Sprintf("%s=%s approval=%s", StepApprove, st.Status, st.Approval))
	}
	return strings.Join(wrong, ", ")
}

// WaitStep polls until the step run ref of one pipeline run satisfies done,
// and returns it.
func (s *Stack) WaitStep(ctx context.Context, pipelineRunID, ref string, done func(StepRunState) bool) (StepRunState, error) {
	for {
		p, ok, err := s.PipelineRun(ctx, pipelineRunID)
		if err == nil && ok {
			if st, found := p.Steps[ref]; found && done(st) {
				return st, nil
			}
		}
		if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
			return StepRunState{}, fmt.Errorf("wait for step %s of pipeline run %s: %w", ref, pipelineRunID, err)
		}
	}
}

// WaitPipeline polls until one pipeline run satisfies done, and returns it.
func (s *Stack) WaitPipeline(ctx context.Context, pipelineRunID string, done func(PipelineRunState) bool) (PipelineRunState, error) {
	for {
		p, ok, err := s.PipelineRun(ctx, pipelineRunID)
		if err == nil && ok && done(p) {
			return p, nil
		}
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return PipelineRunState{}, fmt.Errorf("wait for pipeline run %s: %w", pipelineRunID, err)
		}
	}
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
