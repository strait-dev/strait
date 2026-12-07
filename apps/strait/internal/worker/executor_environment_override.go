package worker

import (
	"context"
	"errors"

	"strait/internal/domain"
	"strait/internal/store"
)

// endpointOverrideVariable is the one environment variable a dispatch reads.
const endpointOverrideVariable = "ENDPOINT_URL"

// applyEnvironmentEndpointOverride only swaps the URL when the override passes
// SSRF validation and the dispatch has no job secrets to redirect. A failed
// lookup keeps the job's own endpoint. An override that is there but cannot be
// opened fails the dispatch, so no run goes to an endpoint it was moved away
// from. Other variables are not opened: the dispatch does not use them.
func (e *Executor) applyEnvironmentEndpointOverride(ctx context.Context, run *domain.JobRun, job *domain.Job) error {
	if job.EnvironmentID == "" {
		return nil
	}
	scope, err := store.NewScope(job.ProjectID, job.EnvironmentID)
	if err != nil {
		e.logger.Warn("failed to resolve environment variables", "run_id", run.ID, "environment_id", job.EnvironmentID, "error", err)
		return nil
	}
	override, _, err := e.store.LookupResolvedEnvironmentVariable(ctx, scope, job.EnvironmentID, endpointOverrideVariable)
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
	if err := validateEndpointURL(override); err != nil {
		e.logger.Warn("environment ENDPOINT_URL failed SSRF validation",
			"run_id", run.ID,
			"environment_id", job.EnvironmentID,
			"error", err,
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
