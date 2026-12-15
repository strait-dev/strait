package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

func (e *Executor) endpointSigningSecret(job *domain.Job) (string, error) {
	secret, err := straitcrypto.DecryptField(e.secretDecryptor, job.EndpointSigningSecret)
	if err != nil {
		return "", newSetupError(true, "decrypt endpoint signing secret: %w", err)
	}
	return secret, nil
}

func newSetupError(permanent bool, format string, args ...any) error {
	return &dispatch.SetupError{Permanent: permanent, Err: fmt.Errorf(format, args...)}
}

// dispatchSecretsCacheKey scopes the secret cache entry by project as well as
// job and environment, so a call for one project can never be served another
// project's secrets even if two jobs ever share an id.
func dispatchSecretsCacheKey(job *domain.Job) string {
	return "secrets:" + job.ProjectID + ":" + job.ID + ":" + job.EnvironmentID
}

func (e *Executor) dispatchSecrets(ctx context.Context, job *domain.Job) ([]domain.JobSecret, error) {
	secretsCacheKey := dispatchSecretsCacheKey(job)
	if cached, ok := dispatchCacheGet[[]domain.JobSecret](ctx, secretsCacheKey); ok {
		return cached, nil
	}

	secrets, err := e.dispatchSecretsCache.Load(ctx, secretsCacheKey, func(loadCtx context.Context) ([]domain.JobSecret, error) {
		scope, err := store.NewProjectScope(job.ProjectID)
		if err != nil {
			return nil, err
		}
		return e.store.ListJobSecretsByJob(loadCtx, scope, job.ID, job.EnvironmentID)
	})
	if err != nil {
		// A deleted project never comes back for this run; anything else,
		// a key store outage included, may pass.
		return nil, newSetupError(errors.Is(err, store.ErrProjectDeleted), "load job %s secrets: %w", job.ID, err)
	}
	dispatchCacheSet(ctx, secretsCacheKey, secrets)
	return secrets, nil
}

func cloneJobSecrets(secrets []domain.JobSecret) []domain.JobSecret {
	if secrets == nil {
		return nil
	}
	out := make([]domain.JobSecret, len(secrets))
	copy(out, secrets)
	return out
}

type dispatchHeaderInputs struct {
	secrets    []domain.JobSecret
	checkpoint *domain.RunCheckpoint
}

func (e *Executor) dispatchHeaderInputs(ctx context.Context, job *domain.Job, run *domain.JobRun) (dispatchHeaderInputs, error) {
	secrets, err := e.dispatchSecrets(ctx, job)
	if err != nil {
		return dispatchHeaderInputs{}, err
	}
	return dispatchHeaderInputs{
		secrets:    secrets,
		checkpoint: e.dispatchCheckpoint(ctx, run),
	}, nil
}

func (e *Executor) dispatchHeaders(ctx context.Context, job *domain.Job, run *domain.JobRun) (map[string]string, error) {
	inputs, err := e.dispatchHeaderInputs(ctx, job, run)
	if err != nil {
		return nil, err
	}
	return buildDispatchHeaders(run, inputs.secrets, inputs.checkpoint), nil
}

// maxCheckpointHeaderBytes leaves a larger checkpoint out of the request.
const maxCheckpointHeaderBytes = 64 << 10

const secretHeaderPrefix = "X-Secret-"

// buildDispatchHeaders returns the headers a job adds to an HTTP call: its
// decrypted secrets (X-Secret-*) and, on retries, the durable-resume headers
// (X-Last-Checkpoint / X-Checkpoint-At / X-Previous-Error). The primary and
// fallback calls share it, so failover keeps both. The run token, signature and
// idempotency key are added by the dispatch target, which writes them last.
func buildDispatchHeaders(run *domain.JobRun, secrets []domain.JobSecret, cp *domain.RunCheckpoint) map[string]string {
	headerCount := len(secrets)
	if run.Attempt > 1 {
		headerCount += 3
	}
	headers := make(map[string]string, headerCount)

	// All secret header keys share one immutable backing string and are sliced
	// from it, so one allocation serves every key. The slices never outlive the
	// backing string they reference, and nothing can mutate a string.
	keyBytes := 0
	for i := range secrets {
		keyBytes += len(secretHeaderPrefix) + len(secrets[i].SecretKey)
	}
	var keyBuilder strings.Builder
	keyBuilder.Grow(keyBytes)
	for i := range secrets {
		keyBuilder.WriteString(secretHeaderPrefix)
		keyBuilder.WriteString(secrets[i].SecretKey)
	}
	keyBlock := keyBuilder.String()
	offset := 0
	for i := range secrets {
		secret := &secrets[i]
		keyLen := len(secretHeaderPrefix) + len(secret.SecretKey)
		headers[keyBlock[offset:offset+keyLen]] = secret.Value.RevealString()
		offset += keyLen
	}

	if run.Attempt > 1 {
		if cp != nil {
			data, _ := json.Marshal(cp.State) //nolint:errchkjson // read from jsonb; anything else sends an empty header
			if len(data) <= maxCheckpointHeaderBytes {
				headers["X-Last-Checkpoint"] = string(data)
				headers["X-Checkpoint-At"] = cp.CreatedAt.Format(time.RFC3339)
			}
		}
		if run.Error != "" {
			headers["X-Previous-Error"] = run.Error
		}
	}
	return headers
}

// dispatchCheckpoint loads the latest run checkpoint for a retry, preferring the
// per-execution dispatch cache populated by the primary path so the fallback path
// reuses it instead of re-querying. Returns nil on the first attempt.
func (e *Executor) dispatchCheckpoint(ctx context.Context, run *domain.JobRun) *domain.RunCheckpoint {
	if run.Attempt <= 1 {
		return nil
	}
	checkpointCacheKey := "checkpoint:" + run.ID
	if cached, ok := dispatchCacheGet[*domain.RunCheckpoint](ctx, checkpointCacheKey); ok {
		return cached
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return nil
	}
	cp, _ := e.store.GetLatestCheckpointScoped(ctx, scope, run.ID)
	if cp != nil {
		dispatchCacheSet(ctx, checkpointCacheKey, cp)
	}
	return cp
}
