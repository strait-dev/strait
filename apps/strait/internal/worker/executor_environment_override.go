package worker

import (
	"context"
	"errors"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// endpointOverrideVariable is the one environment variable a dispatch reads.
const endpointOverrideVariable = "ENDPOINT_URL"

// applyEnvironmentEndpointOverride only swaps the URL when the deployment's
// outbound guard accepts the override as written and the dispatch has no job
// secrets to redirect. The guard resolves no name here: the dial judges the
// answers, so an override whose name does not resolve never sends the run to the
// job's endpoint instead. A failed read of the variable keeps the job's own
// endpoint. An override that is there but cannot be opened fails the dispatch, so
// no run goes to an endpoint it was moved away from. Other variables are not
// opened: the dispatch does not use them.
//
//nolint:maintidx // the override read, refusal and guard checks stay in one path.
func (e *Executor) applyEnvironmentEndpointOverride(ctx context.Context, run *domain.JobRun, job *domain.Job) error {
	if job.EnvironmentID == "" {
		return nil
	}
	scope, err := store.NewScope(job.ProjectID, job.EnvironmentID)
	if err != nil {
		e.logger.Warn("failed to resolve environment variables", "run_id", run.ID, "environment_id", job.EnvironmentID, "error", err)
		return nil
	}
	readCtx, cancel := runContext(ctx, run)
	defer cancel()
	override, _, err := e.store.LookupResolvedEnvironmentVariable(readCtx, scope, job.EnvironmentID, endpointOverrideVariable)
	if errors.Is(err, store.ErrValueNotOpened) {
		return newSetupError(false, "resolve environment %s variables: %w", job.EnvironmentID, err)
	}
	if err != nil {
		e.logger.Warn("failed to resolve environment variables", "run_id", run.ID, "environment_id", job.EnvironmentID, "error", err)
		return nil
	}
	if override == "" {
		return nil
	}
	if err := e.endpointGuard.ValidateWrittenWithPortList(override); err != nil || (e.endpointRequireTLS && !httputil.URLIsHTTPS(override)) {
		if err == nil {
			err = errors.New("URL must use https")
		}
		e.logger.Warn("environment ENDPOINT_URL failed SSRF validation",
			"run_id", run.ID,
			"environment_id", job.EnvironmentID,
			// The variable is sealed at rest; a parse error would repeat it.
			"error", httputil.SanitizeHTTPClientError(err),
		)
		return nil
	}
	secrets, err := e.dispatchSecrets(ctx, job)
	if err != nil {
		e.logger.Warn("environment ENDPOINT_URL ignored because dispatch secrets could not be checked",
			"run_id", run.ID,
			"environment_id", job.EnvironmentID,
			"error", err,
		)
		return nil
	}
	if len(secrets) > 0 {
		e.logger.Warn("environment ENDPOINT_URL ignored because job dispatch includes secrets",
			"run_id", run.ID,
			"environment_id", job.EnvironmentID,
		)
		return nil
	}
	e.logger.Info("overriding endpoint URL from environment",
		"run_id", run.ID,
		"environment_id", job.EnvironmentID,
	)
	job.EndpointURL = override
	return nil
}
