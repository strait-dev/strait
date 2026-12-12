package domain

import "time"

// RunTokenIssuer is the JWT issuer used for SDK run tokens minted for a
// specific job run. Verifiers must reject run tokens with any other issuer.
const RunTokenIssuer = "strait:run-token"

// runTokenMargin is how long a run token outlives what bounds it, so a callback
// sent at the last moment is still accepted.
const runTokenMargin = 60 * time.Second

// RunTokenExpiry is when a run token minted at now stops working: after the run
// timeout, which spans retries and waits. For a run without one it is after the
// job timeout, or after the attempt's own timeout when a workflow step or
// adaptive timeouts made it longer. The claim fence refuses the token earlier, once the run ends or
// moves on.
func RunTokenExpiry(run *JobRun, jobTimeoutSecs int, now time.Time) time.Time {
	if run.DeadlineAt != nil {
		return run.DeadlineAt.Add(runTokenMargin)
	}
	timeoutSecs := max(jobTimeoutSecs, run.TimeoutSecsOverride)
	return now.Add(time.Duration(timeoutSecs)*time.Second + runTokenMargin)
}
