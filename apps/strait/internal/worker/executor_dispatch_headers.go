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

// dispatchHeaderBatchReader is the store's one-round-trip dispatch header read.
// Stores that do not implement it keep the separate secrets and checkpoint reads.
type dispatchHeaderBatchReader interface {
	ReadDispatchHeaderInputs(
		ctx context.Context,
		secretScope store.ProjectScope,
		jobID, environment string,
		runScope store.ProjectScope,
		runID string,
	) (store.DispatchHeaderRead, error)
}

func (e *Executor) dispatchSecrets(ctx context.Context, job *domain.Job) ([]domain.JobSecret, error) {
	secretsCacheKey := dispatchSecretsCacheKey(job)
	if cached, ok := dispatchCacheGet[[]domain.JobSecret](ctx, secretsCacheKey); ok {
		return cached, nil
	}
	return e.loadDispatchSecrets(ctx, secretsCacheKey, job, func(loadCtx context.Context) ([]domain.JobSecret, error) {
		return e.readJobSecrets(loadCtx, job)
	})
}

func (e *Executor) readJobSecrets(ctx context.Context, job *domain.Job) ([]domain.JobSecret, error) {
	if reader, ok := e.store.(dispatchHeaderBatchReader); ok {
		scope, err := store.NewProjectScope(job.ProjectID)
		if err == nil {
			read, readErr := reader.ReadDispatchHeaderInputs(ctx, scope, job.ID, job.EnvironmentID, store.ProjectScope{}, "")
			if readErr == nil {
				return read.Secrets, nil
			}
		}
	}
	return e.listJobSecrets(ctx, job)
}

func (e *Executor) loadDispatchSecrets(
	ctx context.Context,
	secretsCacheKey string,
	job *domain.Job,
	loader func(context.Context) ([]domain.JobSecret, error),
) ([]domain.JobSecret, error) {
	secrets, err := e.dispatchSecretsCache.Load(ctx, secretsCacheKey, loader)
	if err != nil {
		// A deleted project never comes back for this run; anything else,
		// a key store outage included, may pass.
		return nil, newSetupError(errors.Is(err, store.ErrProjectDeleted), "load job %s secrets: %w", job.ID, err)
	}
	dispatchCacheSet(ctx, secretsCacheKey, secrets)
	return secrets, nil
}

func (e *Executor) listJobSecrets(ctx context.Context, job *domain.Job) ([]domain.JobSecret, error) {
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	return e.store.ListJobSecretsByJob(ctx, scope, job.ID, job.EnvironmentID)
}

func (e *Executor) readDispatchHeaderInputs(
	ctx context.Context,
	reader dispatchHeaderBatchReader,
	job *domain.Job,
	run *domain.JobRun,
) (store.DispatchHeaderRead, error) {
	secretScope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return store.DispatchHeaderRead{}, err
	}
	runScope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return store.DispatchHeaderRead{}, err
	}
	return reader.ReadDispatchHeaderInputs(ctx, secretScope, job.ID, job.EnvironmentID, runScope, run.ID)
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

// maxCheckpointBytes leaves a larger checkpoint out of the call.
const maxCheckpointBytes = 64 << 10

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

	if resume := callResume(run, cp); resume != nil {
		if len(resume.Checkpoint) > 0 {
			headers["X-Last-Checkpoint"] = string(resume.Checkpoint)
			headers["X-Checkpoint-At"] = resume.CheckpointAt.Format(time.RFC3339)
		}
		if resume.PreviousError != "" {
			headers["X-Previous-Error"] = resume.PreviousError
		}
	}
	return headers
}

// callResume is what the earlier attempts of a run left for this one, over HTTP and on a worker alike. It is nil on
// the first attempt and when they left nothing. A checkpoint over the limit is left out.
func callResume(run *domain.JobRun, cp *domain.RunCheckpoint) *domain.CallResume {
	if run.Attempt <= 1 {
		return nil
	}
	resume := domain.CallResume{PreviousError: run.Error}
	if cp != nil {
		data, _ := json.Marshal(cp.State) //nolint:errchkjson // read from jsonb; anything else sends no checkpoint
		if len(data) > 0 && len(data) <= maxCheckpointBytes {
			resume.Checkpoint, resume.CheckpointAt = data, cp.CreatedAt
		}
	}
	if len(resume.Checkpoint) == 0 && resume.PreviousError == "" {
		return nil
	}
	return &resume
}

func dispatchCheckpointCacheKey(runID string) string {
	return "checkpoint:" + runID
}

func (e *Executor) readDispatchCheckpoint(ctx context.Context, run *domain.JobRun) (*domain.RunCheckpoint, bool) {
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return nil, false
	}
	cp, err := e.store.GetLatestCheckpointScoped(ctx, scope, run.ID)
	if err != nil {
		return nil, false
	}
	return cp, true
}

// dispatchCheckpoint loads the latest run checkpoint for a retry, preferring the
// per-execution dispatch cache populated by the primary path so the fallback path
// reuses it instead of re-querying. Returns nil on the first attempt. A missing
// checkpoint is cached for the execution too, so the fallback does not query again.
func (e *Executor) dispatchCheckpoint(ctx context.Context, run *domain.JobRun) *domain.RunCheckpoint {
	if run.Attempt <= 1 {
		return nil
	}
	checkpointCacheKey := dispatchCheckpointCacheKey(run.ID)
	if cached, ok := dispatchCacheGet[*domain.RunCheckpoint](ctx, checkpointCacheKey); ok {
		return cached
	}
	cp, loaded := e.readDispatchCheckpoint(ctx, run)
	if loaded {
		dispatchCacheSet(ctx, checkpointCacheKey, cp)
	}
	return cp
}
