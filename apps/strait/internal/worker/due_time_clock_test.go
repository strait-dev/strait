package worker

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The database clock decides when a retry is due and when a run expires. Code of the queue
// and the worker may hold such a time on the clock of its process only to give it to a store
// write, which keeps how far away it is and adds that to now() (store.dueDelay).
var (
	// processDueTime is a time ahead counted from the clock of the process.
	processDueTime = regexp.MustCompile(`\b(time\.Now\(\)|[pP]rocessNow\(\)|now|finishedAt)(\.UTC\(\))?\.Add\([^-]`)
	// processJudgesDueTime is a stored due time or expiry compared on the process clock.
	processJudgesDueTime = regexp.MustCompile(
		`(NextRetryAt|ExpiresAt|ScheduledAt)\)?\.(Before|After|Compare|Sub)\(|time\.(Since|Until)\([^)]*(NextRetryAt|ExpiresAt|ScheduledAt)`)
	// boundDueTime is a statement that takes a due time or an expiry from its caller.
	boundDueTime = regexp.MustCompile(`(?i)\b(next_retry_at|expires_at)\s*(=|<>|[<>]=?)\s*(\$\d|'|"\s*\+)`)
)

// acceptedProcessTimes are the lines that match and are right. The store takes the delay out of
// the first group. The second group never reaches a run.
var acceptedProcessTimes = []string{
	"worker/backoff.go: return time.Now().Add(NextRetryDelay(attempt))",
	"worker/executor_contracts.go: return time.Now().Add(retryDelay(p.retryRules(), attempt))",
	"worker/executor_dispatch_guards.go: probeAt := time.Now().Add(domain.EndpointProbeCooldown)",
	"worker/executor_dispatch_job.go: retryAt := time.Now().Add(workflowStepVisibilityRetryDelay)",
	"worker/executor_failure_transition.go: if floor := now.Add(min(rejected.RetryAfter, limit)); floor.After(at) {",
	"worker/executor_limits.go: retryAt := time.Now().Add(admissionBackoff(failures))",
	"worker/executor_snooze.go: if latest := now.Add(maxSnoozeDelay); wake.After(latest) {",
	"worker/executor_worker_mode.go: e.waitRun(ctx, run, \"waiting for a worker that runs the job\", new(time.Now().Add(noWorkerForJobWait)))",
	"worker/executor_worker_mode.go: e.waitRun(ctx, run, \"waiting for a worker that takes the call\", new(time.Now().Add(callNotSentWait)))",

	"queue/enqueue_retry.go: deadline := time.Now().Add(cfg.MaxElapsed)",
	"queue/enqueue_retry.go: if time.Now().Add(delay).After(deadline) {",
	"queue/pgque_batch.go: deadline = time.Now().Add(pgQueSliceWait)",
	"queue/pgque_batch.go: if first := time.Now().Add(pgQueLookGap); state.nextLook.Before(first) {",
	"queue/pgque_turns.go: state.nextLook = time.Now().Add(max(state.lookGap, pgQueLookRest*time.Since(began)))",
	// A guess of the state the database will give the run; the insert decides it.
	"queue/pgque_enqueue.go: if run.ScheduledAt != nil && run.ScheduledAt.After(store.ProcessNow()) {",
	// A metric.
	"queue/pgque_ready.go: if lag := time.Since(*run.NextRetryAt).Seconds(); lag >= 0 {",
	"queue/pgque_route.go: expiresAt: time.Now().Add(pgQueWorkerRouteCacheTTL),",
	"worker/executor_metadata_cache.go: expiresAt: time.Now().Add(c.ttl),",
}

// processClockLines returns the lines of code that count or judge a due time by the process clock.
func processClockLines(file, source string) []string {
	var found []string
	for line := range strings.Lines(source) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "//") {
			continue
		}
		if processDueTime.MatchString(line) || processJudgesDueTime.MatchString(line) || boundDueTime.MatchString(line) {
			found = append(found, file+": "+line)
		}
	}
	return found
}

func TestDUR095_DueTimesDoNotComeFromTheProcessClock(t *testing.T) {
	t.Parallel()

	t.Run("DUR-095 the queue and the worker hold no due time or expiry of their own clock", func(t *testing.T) {
		t.Parallel()
		var found []string
		for _, dir := range []string{"queue", "worker"} {
			files, err := filepath.Glob(filepath.Join("..", dir, "*.go"))
			require.NoError(t, err)
			require.NotEmpty(t, files)
			for _, file := range files {
				if strings.HasSuffix(file, "_test.go") {
					continue
				}
				source, err := os.ReadFile(file)
				require.NoError(t, err)
				found = append(found, processClockLines(dir+"/"+filepath.Base(file), string(source))...)
			}
		}
		slices.Sort(found)

		assert.Subset(t, acceptedProcessTimes, slices.Compact(slices.Clone(found)),
			"give the store a delay, or let the statement use now(); accept a line only when the store takes the delay out of it")
		assert.Subset(t, found, acceptedProcessTimes, "an accepted line is gone: remove it from the list")
	})

	t.Run("DUR-095 the guard sees each way to use the process clock", func(t *testing.T) {
		t.Parallel()
		for _, line := range []string{
			`run.ExpiresAt = new(time.Now().Add(ttl))`,
			`retryAt := time.Now().UTC().Add(delay)`,
			`fields[fieldNextRetryAt] = now.Add(delay)`,
			`at := store.ProcessNow().Add(delay)`,
			`if run.ExpiresAt.Before(now) {`,
			`wait := time.Until(*run.NextRetryAt)`,
			`UPDATE runs SET next_retry_at = $2 WHERE id = $1`,
			`AND (r.expires_at IS NULL OR r.expires_at > $3)`,
		} {
			assert.Len(t, processClockLines("a.go", line), 1, line)
		}
		for _, line := range []string{
			`AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())`,
			`since := now.Add(-24 * time.Hour)`,
			`// retryAt := time.Now().Add(delay)`,
		} {
			assert.Empty(t, processClockLines("a.go", line), line)
		}
	})
}
