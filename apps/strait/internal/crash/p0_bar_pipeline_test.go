//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

// TestP0BarPipelineKills puts pipeline runs in the P0 kill mix: a job load and
// a pipeline load (a branch and an approval step) run together while the API
// and engine processes die at kill points and at random times. The endpoint
// honors the key and fails one call in ten, so step retries are in the mix.
func TestP0BarPipelineKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultPullRequestKills)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(kills)*time.Second+15*time.Minute)
	defer cancel()

	workerArmed := map[string]string{crashpoint.EnvVar: mixWorkerSpec}
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI, Env: map[string]string{crashpoint.EnvVar: mixAPISpec}},
			{Name: "engine-1", Mode: ModeEngine, Env: workerArmed},
			{Name: "engine-2", Mode: ModeEngine, Env: workerArmed},
		},
		Endpoint: EndpointConfig{Dedupe: true, FailRate: 0.1, MaxLatency: 50 * time.Millisecond},
	})
	watchPipelines(t, s)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "p0-bar-mix"})
	require.NoError(t, err)
	pipe, err := s.CreatePipeline(ctx, PipelineSpec{Name: "p0-bar-pipeline", Approval: true})
	require.NoError(t, err)

	approver := s.StartApprover(ctx, 0)
	jobLoad := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 10})
	pipeLoad := s.StartPipelineLoad(ctx, PipelineLoadConfig{PipelineID: pipe.ID, Rate: 3})
	swept := sweepKillPoints(ctx, t, s)
	stats, killErr := RunKills(ctx, KillPlan{Kills: kills, Targets: s.Processes()})
	jobsAccepted, jobsFailed := jobLoad.Stop()
	pipesAccepted, pipesFailed := pipeLoad.Stop()
	require.NoError(t, killErr, stats.String())
	maps.Copy(jobsAccepted, swept)

	rep, err := s.WaitPipelinesFinished(ctx, pipesAccepted, recoveryBound, AllowAnyTerminal())
	approved, calls := approver.Stop()
	require.NoError(t, err)
	// Every job run is terminal now, so this read only adds the accepted job
	// keys to the check.
	jobs, err := s.WaitFinished(ctx, jobsAccepted, time.Minute, AllowAnyTerminal())
	require.NoError(t, err)
	t.Logf("kill loop: %s", stats)
	t.Logf("pipelines: %s", rep)
	t.Logf("all job runs (standalone and pipeline steps): %s", jobs)
	t.Logf("approver: approved=%d calls=%d", approved, calls)
	for _, p := range rep.Problems() {
		t.Logf("pipeline problem: %s", p)
	}
	if len(rep.NotCompleted) > 0 {
		t.Logf("pipeline runs that finished without completing: %v", rep.NotCompleted)
	}
	if n := len(jobsFailed) + len(pipesFailed); n > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: jobs %v, pipelines %v", n, jobsFailed, pipesFailed)
	}

	t.Run("the kill loop saw only the kills it caused", func(t *testing.T) {
		assert.Equal(t, kills, stats.Total, stats.String())
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		assert.Positive(t, stats.Crashpoint, "no kill point fired: %s", stats)
		assert.Positive(t, stats.Harness, "no random kill happened: %s", stats)
	})

	// DUR-001 and DUR-004 ask for a terminal state, not completion: a step
	// that loses its whole attempt budget to kills fails its pipeline run,
	// which is finished, not lost. Such runs are logged above.
	t.Run("DUR-005 pipeline runs in the kill mix are not lost, repeated, or stuck", func(t *testing.T) {
		require.Positive(t, rep.Accepted, "the load triggered no pipeline run")
		require.Positive(t, approved, "no pipeline run reached its approval")
		assert.Empty(t, rep.Missing, "accepted pipeline runs with no row")
		assert.Empty(t, rep.NotFinished, rep.String())
		assert.Equal(t, rep.Created, rep.Finished, rep.String())
		assert.Empty(t, rep.DuplicateTriggers, "pipeline trigger keys with more than one run")
		assert.Empty(t, rep.WrongSteps, "completed pipeline runs with wrong step runs")
		assert.Empty(t, rep.RepeatedStepStarts, "step runs that started more than one job run")
		assert.Empty(t, rep.StepJobMismatch, "step runs that disagree with their job run")
		assert.Empty(t, rep.ApprovalWithoutRow, "pipeline runs waiting on an approval step with no approval row")
		assert.Empty(t, jobs.Problems(), jobs.String())
		assert.Less(t, rep.RecoveryTime, recoveryBound, rep.String())
	})
}
