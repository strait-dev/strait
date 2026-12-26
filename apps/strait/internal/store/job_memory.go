package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

const (
	jobMemoryQuotaKindPerKey = "per_key"
	jobMemoryQuotaKindPerJob = "per_job"
)

type JobMemoryQuotaError struct {
	Kind string
	Max  int
}

func (e *JobMemoryQuotaError) Error() string {
	switch e.Kind {
	case jobMemoryQuotaKindPerKey:
		return fmt.Sprintf("%s: %d", ErrJobMemoryPerKeyLimitExceeded, e.Max)
	case jobMemoryQuotaKindPerJob:
		return fmt.Sprintf("%s: %d", ErrJobMemoryPerJobLimitExceeded, e.Max)
	default:
		return "job memory quota exceeded"
	}
}

func (e *JobMemoryQuotaError) Is(target error) bool {
	switch target {
	case ErrJobMemoryPerKeyLimitExceeded:
		return e.Kind == jobMemoryQuotaKindPerKey
	case ErrJobMemoryPerJobLimitExceeded:
		return e.Kind == jobMemoryQuotaKindPerJob
	default:
		return false
	}
}

// UpsertJobMemory writes one memory key of a job of the scope's project.
func (q *Queries) UpsertJobMemory(ctx context.Context, scope ProjectScope, mem *domain.JobMemory) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertJobMemory")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("upsert job memory: %w", err)
	}
	if mem.ProjectID != projectID {
		return fmt.Errorf("upsert job memory: project_id: %w", ErrScopeMismatch)
	}

	query := `
		WITH inserted AS (
			INSERT INTO job_memory (job_id, project_id, environment_id, memory_key, value, size_bytes, ttl_expires_at)
			VALUES ($1, $2, (SELECT j.environment_id FROM jobs j WHERE j.id = $1), $3, $4::jsonb, $5::int, $6::timestamptz)
			ON CONFLICT (project_id, job_id, memory_key) DO NOTHING
			RETURNING id, created_at, updated_at
		),
		updated AS (
			UPDATE job_memory
			SET value = $4::jsonb,
			    size_bytes = $5::int,
			    ttl_expires_at = $6::timestamptz,
			    updated_at = NOW()
			WHERE project_id = $2
			  AND job_id = $1
			  AND memory_key = $3
			  AND NOT EXISTS (SELECT 1 FROM inserted)
			  AND (
			      value IS DISTINCT FROM $4::jsonb
			      OR size_bytes IS DISTINCT FROM $5::int
			      OR ttl_expires_at IS DISTINCT FROM $6::timestamptz
			  )
			RETURNING id, created_at, updated_at
		),
		selected AS (
			SELECT id, created_at, updated_at FROM inserted
			UNION ALL
			SELECT id, created_at, updated_at FROM updated
			UNION ALL
			SELECT id, created_at, updated_at
			FROM job_memory
			WHERE project_id = $2
			  AND job_id = $1
			  AND memory_key = $3
			  AND NOT EXISTS (SELECT 1 FROM inserted)
			  AND NOT EXISTS (SELECT 1 FROM updated)
		)
		SELECT id, created_at, updated_at FROM selected LIMIT 1`

	err = q.db.QueryRow(ctx, query,
		mem.JobID, mem.ProjectID, mem.MemoryKey, mem.Value, mem.SizeBytes, mem.TTLExpiresAt,
	).Scan(&mem.ID, &mem.CreatedAt, &mem.UpdatedAt)
	if err != nil {
		return fmt.Errorf("upsert job memory: %w", err)
	}
	return nil
}

// UpsertJobMemoryWithQuota is UpsertJobMemory held to the size limits, under a
// per job advisory lock so that concurrent writers cannot pass them together.
//
//nolint:gocognit // The quota checks and the write share one advisory lock.
func (q *Queries) UpsertJobMemoryWithQuota(ctx context.Context, scope ProjectScope, mem *domain.JobMemory, maxPerKey, maxPerJob int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertJobMemoryWithQuota")
	defer span.End()

	if maxPerKey > 0 && mem.SizeBytes > maxPerKey {
		return &JobMemoryQuotaError{Kind: jobMemoryQuotaKindPerKey, Max: maxPerKey}
	}

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("upsert job memory with quota: %w", err)
	}
	_, ok := q.db.(TxBeginner)
	if !ok {
		return errors.New("upsert job memory with quota: db does not support transactions")
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		if err := txQ.AdvisoryXactLock(ctx, hashString(mem.JobID)); err != nil {
			return fmt.Errorf("advisory lock: %w", err)
		}

		existing, err := txQ.GetJobMemory(ctx, scope, mem.JobID, mem.MemoryKey)
		if err != nil {
			return fmt.Errorf("get existing job memory: %w", err)
		}

		currentTotal, err := txQ.SumJobMemorySizeBytes(ctx, scope, mem.JobID)
		if err != nil {
			return fmt.Errorf("sum job memory size: %w", err)
		}

		existingSize := 0
		if existing != nil {
			existingSize = existing.SizeBytes
		}
		if maxPerJob > 0 && currentTotal-existingSize+mem.SizeBytes > maxPerJob {
			return &JobMemoryQuotaError{Kind: jobMemoryQuotaKindPerJob, Max: maxPerJob}
		}

		if err := txQ.UpsertJobMemory(ctx, scope, mem); err != nil {
			return fmt.Errorf("upsert job memory: %w", err)
		}
		return nil
	})
}

//nolint:cyclop,gocognit,gocyclo,maintidx // The run check, the quota checks and the write share one transaction.
func (q *Queries) UpsertJobMemoryWithQuotaForActiveRun(ctx context.Context, scope ProjectScope, runID string, mem *domain.JobMemory, maxPerKey, maxPerJob, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertJobMemoryWithQuotaForActiveRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("upsert active job memory with quota: %w", err)
	}
	if mem.ProjectID != projectID {
		return fmt.Errorf("upsert active job memory with quota: project_id: %w", ErrScopeMismatch)
	}
	if maxPerKey > 0 && mem.SizeBytes > maxPerKey {
		return &JobMemoryQuotaError{Kind: jobMemoryQuotaKindPerKey, Max: maxPerKey}
	}

	_, ok := q.db.(TxBeginner)
	if !ok {
		return errors.New("upsert active job memory with quota: db does not support transactions")
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		var active bool
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		if err := txQ.db.QueryRow(ctx, `
			SELECT TRUE
			FROM runs jr
			WHERE jr.id = $1
			  AND jr.definition_id = $2
			  AND jr.attempt = $3
			  AND jr.state IN ('running', 'waiting') AND `+runHeldClaim("jr", 4)+`
			  AND `+runOfProject("jr", 5)+`
			FOR UPDATE OF jr`, runID, mem.JobID, attempt, runClaimParam(ctx, runID), projectID).Scan(&active); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return txQ.refusedRunTokenWrite(ctx, scope, runID, attempt)
			}
			return fmt.Errorf("verify active run for job memory: %w", err)
		}

		if err := txQ.AdvisoryXactLock(ctx, hashString(mem.JobID)); err != nil {
			return fmt.Errorf("advisory lock: %w", err)
		}

		existing, err := txQ.GetJobMemory(ctx, scope, mem.JobID, mem.MemoryKey)
		if err != nil {
			return fmt.Errorf("get existing job memory: %w", err)
		}

		currentTotal, err := txQ.SumJobMemorySizeBytes(ctx, scope, mem.JobID)
		if err != nil {
			return fmt.Errorf("sum job memory size: %w", err)
		}

		existingSize := 0
		if existing != nil {
			existingSize = existing.SizeBytes
		}
		if maxPerJob > 0 && currentTotal-existingSize+mem.SizeBytes > maxPerJob {
			return &JobMemoryQuotaError{Kind: jobMemoryQuotaKindPerJob, Max: maxPerJob}
		}

		if err := txQ.UpsertJobMemory(ctx, scope, mem); err != nil {
			return fmt.Errorf("upsert job memory: %w", err)
		}
		return nil
	})
}

// GetJobMemory returns one unexpired memory key, or nil when there is none.
func (q *Queries) GetJobMemory(ctx context.Context, scope ProjectScope, jobID, key string) (*domain.JobMemory, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobMemory")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job memory: %w", err)
	}

	query := `
		SELECT id, job_id, project_id, memory_key, value, size_bytes, ttl_expires_at, created_at, updated_at
		FROM job_memory
		WHERE project_id = $3 AND job_id = $1 AND memory_key = $2
		  AND (ttl_expires_at IS NULL OR ttl_expires_at > NOW())`

	var mem domain.JobMemory
	err = q.db.QueryRow(ctx, query, jobID, key, projectID).Scan(
		&mem.ID, &mem.JobID, &mem.ProjectID, &mem.MemoryKey, &mem.Value,
		&mem.SizeBytes, &mem.TTLExpiresAt, &mem.CreatedAt, &mem.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get job memory: %w", err)
	}
	return &mem, nil
}

// GetJobMemoryForActiveRun returns a memory row only if the supplied run is
// active for the given attempt. Memory is keyed on the job, so
// we additionally cross-check that the run identifies the same job.
func (q *Queries) GetJobMemoryForActiveRun(ctx context.Context, scope ProjectScope, runID, jobID, key string, attempt int) (*domain.JobMemory, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobMemoryForActiveRun")
	defer span.End()

	if err := q.requireRunHeld(ctx, scope, runID, jobID, attempt); err != nil {
		return nil, err
	}
	return q.GetJobMemory(ctx, scope, jobID, key)
}

// ListJobMemoryForActiveRun mirrors ListJobMemory but rejects callers whose
// run/attempt is no longer active.
func (q *Queries) ListJobMemoryForActiveRun(ctx context.Context, scope ProjectScope, runID, jobID string, attempt int) ([]domain.JobMemory, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobMemoryForActiveRun")
	defer span.End()

	if err := q.requireRunHeld(ctx, scope, runID, jobID, attempt); err != nil {
		return nil, err
	}
	return q.ListJobMemory(ctx, scope, jobID)
}

// ListJobMemory returns the unexpired memory of a job, by key.
func (q *Queries) ListJobMemory(ctx context.Context, scope ProjectScope, jobID string) ([]domain.JobMemory, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobMemory")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list job memory: %w", err)
	}

	query := `
		SELECT id, job_id, project_id, memory_key, value, size_bytes, ttl_expires_at, created_at, updated_at
		FROM job_memory
		WHERE project_id = $2 AND job_id = $1
		  AND (ttl_expires_at IS NULL OR ttl_expires_at > NOW())
		ORDER BY memory_key ASC
		LIMIT 10000`

	rows, err := q.db.Query(ctx, query, jobID, projectID)
	if err != nil {
		return nil, fmt.Errorf("list job memory: %w", err)
	}
	defer rows.Close()

	items := make([]domain.JobMemory, 0, 16)
	for rows.Next() {
		var mem domain.JobMemory
		if err := rows.Scan(
			&mem.ID, &mem.JobID, &mem.ProjectID, &mem.MemoryKey, &mem.Value,
			&mem.SizeBytes, &mem.TTLExpiresAt, &mem.CreatedAt, &mem.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("list job memory scan: %w", err)
		}
		items = append(items, mem)
	}
	return items, rows.Err()
}

// DeleteJobMemory removes one memory key. A key that is not there is no error.
func (q *Queries) DeleteJobMemory(ctx context.Context, scope ProjectScope, jobID, key string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJobMemory")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete job memory: %w", err)
	}
	_, err = q.db.Exec(ctx,
		`DELETE FROM job_memory WHERE project_id = $3 AND job_id = $1 AND memory_key = $2`,
		jobID, key, projectID)
	if err != nil {
		return fmt.Errorf("delete job memory: %w", err)
	}
	return nil
}

func (q *Queries) DeleteJobMemoryForActiveRun(ctx context.Context, scope ProjectScope, runID, jobID, key string, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJobMemoryForActiveRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete active job memory: %w", err)
	}

	var active bool
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	query := `
		WITH active_run AS (
			SELECT jr.id
			FROM runs jr
			WHERE jr.id = $1
			  AND jr.definition_id = $2
			  AND jr.attempt = $4
			  AND jr.state IN ('running', 'waiting') AND ` + runHeldClaim("jr", 5) + `
			  AND ` + runOfProject("jr", 6) + `
			FOR UPDATE OF jr
		),
		deleted AS (
			DELETE FROM job_memory
			WHERE job_id = $2
			  AND memory_key = $3
			  AND project_id = $6
			  AND EXISTS (SELECT 1 FROM active_run)
			RETURNING 1
		)
		SELECT EXISTS (SELECT 1 FROM active_run)`
	if err := q.db.QueryRow(ctx, query, runID, jobID, key, attempt, runClaimParam(ctx, runID), projectID).Scan(&active); err != nil {
		return fmt.Errorf("delete active job memory: %w", err)
	}
	if !active {
		return q.refusedRunTokenWrite(ctx, scope, runID, attempt)
	}
	return nil
}

// SumJobMemorySizeBytes returns the size of the unexpired memory of a job.
func (q *Queries) SumJobMemorySizeBytes(ctx context.Context, scope ProjectScope, jobID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SumJobMemorySizeBytes")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("sum job memory size: %w", err)
	}
	var total int
	err = q.db.QueryRow(ctx,
		`SELECT COALESCE(SUM(size_bytes), 0) FROM job_memory
		 WHERE project_id = $2 AND job_id = $1 AND (ttl_expires_at IS NULL OR ttl_expires_at > NOW())`,
		jobID, projectID,
	).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("sum job memory size: %w", err)
	}
	return total, nil
}

// jobMemoryDeleteBatch is the LIMIT of one delete of expired entries.
const jobMemoryDeleteBatch = 10000

func (q *Queries) DeleteExpiredJobMemory(ctx context.Context) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteExpiredJobMemory")
	defer span.End()

	// Delete in batches of 10000 to avoid unbounded deletes that could lock
	// the table for extended periods under heavy write load.
	var totalDeleted int64
	for {
		tag, err := q.db.Exec(ctx, `
			DELETE FROM job_memory
			WHERE ctid IN (
				SELECT ctid FROM job_memory
				WHERE ttl_expires_at IS NOT NULL AND ttl_expires_at <= NOW()
				LIMIT 10000
			)`)
		if err != nil {
			return totalDeleted, fmt.Errorf("delete expired job memory: %w", err)
		}
		n := tag.RowsAffected()
		totalDeleted += n
		if n < jobMemoryDeleteBatch {
			break
		}
	}
	return totalDeleted, nil
}
