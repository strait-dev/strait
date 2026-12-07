package domain

import "time"

// RunTokenIssuer is the JWT issuer used for SDK run tokens minted for a
// specific job run. Verifiers must reject run tokens with any other issuer.
const RunTokenIssuer = "strait:run-token"

// runTokenMargin is how long a run token outlives what bounds it, so a callback
// sent at the last moment is still accepted.
const runTokenMargin = 60 * time.Second

// RunTokenExpiry is when a run token minted at now stops working: after the run
// timeout, which spans retries and waits, or after the job timeout for a run
// without one. The claim fence refuses the token earlier, once the run ends or
// moves on.
func RunTokenExpiry(run *JobRun, jobTimeoutSecs int, now time.Time) time.Time {
	if run.DeadlineAt != nil {
		return run.DeadlineAt.Add(runTokenMargin)
	}
	return now.Add(time.Duration(jobTimeoutSecs)*time.Second + runTokenMargin)
}
