package worker

import (
	"context"

	"strait/internal/domain"
)

// RunAdmission is the per-run limit seam. The executor calls AdmitRun after it
// has resolved the job and before it starts the run. A nil RunAdmission admits
// every run.
//
// AdmitRun returns a release function that the executor calls when the run
// leaves the executor, whether it succeeded or failed; release may be nil when
// the check holds nothing. A non-nil error rejects the run: the executor fails
// it as a system failure with the error text as the reason.
type RunAdmission interface {
	AdmitRun(ctx context.Context, job *domain.Job, run *domain.JobRun) (release func(), err error)
}

// admitRun applies the configured RunAdmission. It reports false when the run
// was rejected and already moved to its failure state.
func (e *Executor) admitRun(ctx context.Context, run *domain.JobRun, job *domain.Job) (func(), bool) {
	if e.runAdmission == nil {
		return nil, true
	}
	release, err := e.runAdmission.AdmitRun(ctx, job, run)
	if err != nil {
		e.logger.Warn("run rejected by limit", "run_id", run.ID, "project_id", job.ProjectID, "error", err)
		e.handleSystemFailureWithJob(ctx, run, job, err.Error())
		return nil, false
	}
	return release, true
}
