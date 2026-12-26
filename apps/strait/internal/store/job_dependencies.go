package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

func (q *Queries) CreateJobDependency(ctx context.Context, dep *domain.JobDependency) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobDependency")
	defer span.End()

	if dep.JobID == dep.DependsOnJobID {
		return errors.New("create job dependency: job cannot depend on itself")
	}

	if dep.ID == "" {
		dep.ID = domain.NewIDString()
	}

	query := `
		WITH inserted AS (
			INSERT INTO job_dependencies (id, job_id, depends_on_job_id, condition)
			VALUES ($1, $2, $3, $4)
			RETURNING created_at
		),
		bumped AS (
			UPDATE jobs
			SET cache_version = cache_version + 1
			FROM inserted
			WHERE jobs.id = $2
			RETURNING jobs.cache_version
		)
		SELECT inserted.created_at, bumped.cache_version, pg_notify('` + jobDependencyChannel + `', $3::text)
		FROM inserted, bumped`

	if dep.Condition == "" {
		dep.Condition = "completed"
	}

	err := q.db.QueryRow(ctx, query, dep.ID, dep.JobID, dep.DependsOnJobID, dep.Condition).Scan(&dep.CreatedAt, &dep.CacheVersion, nil)
	if err != nil {
		return fmt.Errorf("create job dependency: %w", err)
	}

	return nil
}

func (q *Queries) ListJobDependencies(ctx context.Context, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobDependency, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobDependencies")
	defer span.End()

	return q.listJobDependencies(ctx, jobID, limit, cursor, "")
}

// ListJobDependenciesScoped is ListJobDependencies for a job of the project.
func (q *Queries) ListJobDependenciesScoped(ctx context.Context, scope ProjectScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobDependency, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobDependenciesScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list job dependencies: %w", err)
	}
	return q.listJobDependencies(ctx, jobID, limit, cursor, projectID)
}

// listJobDependencies lists the dependencies of a job. A projectID holds the job to that project.
func (q *Queries) listJobDependencies(ctx context.Context, jobID string, limit int, cursor *domain.PageCursor, projectID string) ([]domain.JobDependency, error) {
	query := `
		SELECT jd.id, jd.job_id, jd.depends_on_job_id, jd.condition, jd.created_at, GREATEST(jd.cache_version, j.cache_version)
		FROM job_dependencies jd
		JOIN jobs j ON j.id = jd.job_id
		WHERE jd.job_id = $1`

	args := sqlArgs{jobID}

	if projectID != "" {
		project := args.add(projectID)
		query += " AND j.project_id = " + project + " AND " + liveProject(project)
	}

	query += keysetAfter(&args, cursor, "jd.created_at", "jd.id", newestFirst)
	query += keysetOrder("jd.created_at", "jd.id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list job dependencies: %w", err)
	}
	defer rows.Close()

	deps := make([]domain.JobDependency, 0, limit)
	for rows.Next() {
		var dep domain.JobDependency
		if err := rows.Scan(&dep.ID, &dep.JobID, &dep.DependsOnJobID, &dep.Condition, &dep.CreatedAt, &dep.CacheVersion); err != nil {
			return nil, fmt.Errorf("list job dependencies scan: %w", err)
		}
		deps = append(deps, dep)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list job dependencies rows: %w", err)
	}

	return deps, nil
}

var ErrJobDependencyNotFound = errors.New("job dependency not found")

func (q *Queries) GetJobDependency(ctx context.Context, scope TenantScope, id string) (*domain.JobDependency, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobDependency")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job dependency: %w", err)
	}

	var dep domain.JobDependency
	err = q.db.QueryRow(ctx, `
		SELECT d.id, d.job_id, d.depends_on_job_id, d.condition, d.created_at, d.cache_version
		FROM job_dependencies d JOIN jobs owner ON owner.id = d.job_id
		WHERE d.id = $1 AND owner.project_id = $2
		  AND ($3::text = '' OR owner.environment_id = NULLIF($3::text, '')::uuid)
		  AND `+liveProject("$2"), id, projectID, environmentID).Scan(
		&dep.ID, &dep.JobID, &dep.DependsOnJobID, &dep.Condition, &dep.CreatedAt, &dep.CacheVersion)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobDependencyNotFound
		}
		return nil, fmt.Errorf("get job dependency: %w", err)
	}
	return &dep, nil
}

func (q *Queries) DeleteJobDependency(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJobDependency")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete job dependency: %w", err)
	}

	query := `
		WITH deleted AS (
			DELETE FROM job_dependencies d USING jobs owner
			WHERE d.id = $1 AND owner.id = d.job_id AND owner.project_id = $2
			  AND ($3::text = '' OR owner.environment_id = NULLIF($3::text, '')::uuid)
			  AND ` + liveProject("$2") + `
			RETURNING d.job_id
		)
		UPDATE jobs
		SET cache_version = cache_version + 1
		FROM deleted
		WHERE jobs.id = deleted.job_id`
	tag, err := q.db.Exec(ctx, query, id, projectID, environmentID)
	if err != nil {
		return fmt.Errorf("delete job dependency: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobDependencyNotFound
	}

	return nil
}

// GetJobDependencyListVersionScoped is GetJobDependencyListVersion for a job of the project. A job
// of another project is not found.
func (q *Queries) GetJobDependencyListVersionScoped(ctx context.Context, scope ProjectScope, jobID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobDependencyListVersionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("get job dependency list version: %w", err)
	}
	var version int64
	err = q.db.QueryRow(ctx, `SELECT cache_version FROM jobs WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), jobID, projectID).Scan(&version)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrJobNotFound
		}
		return 0, fmt.Errorf("get job dependency list version: %w", err)
	}
	return version, nil
}

func (q *Queries) GetJobDependencyListVersion(ctx context.Context, jobID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobDependencyListVersion")
	defer span.End()

	var version int64
	err := q.db.QueryRow(ctx, `SELECT cache_version FROM jobs WHERE id = $1`, jobID).Scan(&version)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrJobNotFound
		}
		return 0, fmt.Errorf("get job dependency list version: %w", err)
	}
	return version, nil
}

func (q *Queries) ListDependentsByDependencyJob(ctx context.Context, dependsOnJobID string) ([]domain.JobDependency, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDependentsByDependencyJob")
	defer span.End()

	return q.listDependentsByDependencyJob(ctx, dependsOnJobID, "")
}

// ListDependentsByDependencyJobScoped is ListDependentsByDependencyJob for dependents that are jobs of
// the project.
func (q *Queries) ListDependentsByDependencyJobScoped(ctx context.Context, scope ProjectScope, dependsOnJobID string) ([]domain.JobDependency, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDependentsByDependencyJobScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list dependents by dependency job: %w", err)
	}
	return q.listDependentsByDependencyJob(ctx, dependsOnJobID, projectID)
}

// listDependentsByDependencyJob lists the jobs that wait on a job. A projectID holds the dependents
// to that project.
func (q *Queries) listDependentsByDependencyJob(ctx context.Context, dependsOnJobID, projectID string) ([]domain.JobDependency, error) {
	args := sqlArgs{dependsOnJobID}
	query := `
		SELECT id, job_id, depends_on_job_id, condition, created_at, cache_version
		FROM job_dependencies
		WHERE depends_on_job_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += ` AND EXISTS (SELECT 1 FROM jobs dependent WHERE dependent.id = job_dependencies.job_id AND dependent.project_id = ` +
			project + ` AND ` + liveProject(project) + `)`
	}
	query += `
		ORDER BY created_at DESC`
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dependents by dependency job: %w", err)
	}
	defer rows.Close()

	deps := make([]domain.JobDependency, 0, 8)
	for rows.Next() {
		var dep domain.JobDependency
		if scanErr := rows.Scan(&dep.ID, &dep.JobID, &dep.DependsOnJobID, &dep.Condition, &dep.CreatedAt, &dep.CacheVersion); scanErr != nil {
			return nil, fmt.Errorf("list dependents by dependency job scan: %w", scanErr)
		}
		deps = append(deps, dep)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list dependents by dependency job rows: %w", err)
	}

	return deps, nil
}

// ListWaitingRunsByJobIDs lists the runs held on their job's dependencies, which have never
// started. A run that started and went back to waiting holds an event or child wait that only
// that wait may end.
func (q *Queries) ListWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, limit int) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWaitingRunsByJobIDs")
	defer span.End()

	return q.listWaitingRunsByJobIDs(ctx, jobIDs, limit, "")
}

// ListWaitingRunsByJobIDsScoped is ListWaitingRunsByJobIDs for runs of the project.
func (q *Queries) ListWaitingRunsByJobIDsScoped(ctx context.Context, scope ProjectScope, jobIDs []string, limit int) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWaitingRunsByJobIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list waiting runs by job ids: %w", err)
	}
	return q.listWaitingRunsByJobIDs(ctx, jobIDs, limit, projectID)
}

// listWaitingRunsByJobIDs lists the runs held on their dependencies. A projectID holds them to that
// project.
func (q *Queries) listWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, limit int, projectID string) ([]domain.JobRun, error) {
	if len(jobIDs) == 0 {
		return nil, nil
	}
	if limit <= 0 {
		limit = 1000
	}

	args := sqlArgs{jobIDs}
	// run-kinds: job. The statement names the job.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.state = 'waiting' AND r.index_state = 'waiting' AND r.next_retry_at IS NULL AND r.started_at IS NULL
		  AND r.definition_id = ANY($1)`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND r.project_id = " + project + " AND " + liveProject(project)
	}
	query += `
		ORDER BY r.created_at
		LIMIT ` + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list waiting runs by job ids: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.JobRun, 0, limit)
	for rows.Next() {
		run, scanErr := dbscan.ScanRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list waiting runs by job ids scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list waiting runs by job ids rows: %w", err)
	}
	return runs, nil
}

func (q *Queries) AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AreJobDependenciesSatisfied")
	defer span.End()

	deps, err := q.ListJobDependencies(ctx, run.JobID, 1000, nil)
	if err != nil {
		return false, fmt.Errorf("list job dependencies: %w", err)
	}
	if len(deps) == 0 {
		return true, nil
	}

	idempotencyKey, dependencyKey := dependencyPairing(run)

	for _, dep := range deps {
		matchedRun, matchErr := q.findLatestTerminalDependencyRun(ctx, dep.DependsOnJobID, idempotencyKey, dependencyKey)
		if matchErr != nil {
			return false, fmt.Errorf("find latest terminal dependency run for %s: %w", dep.DependsOnJobID, matchErr)
		}
		if matchedRun == nil {
			return false, nil
		}

		met, err := dependencyConditionMet(dep.Condition, matchedRun.Status)
		if err != nil || !met {
			return false, err
		}
	}

	return true, nil
}

// dependencyPairing returns the key that picks which run of a dependency decides for run: its idempotency key, or
// else its dependency key. With neither, the last run to end decides. The key of an event's run names the event and
// the subscription, which no upstream run shares, so it pairs nothing.
func dependencyPairing(run *domain.JobRun) (idempotencyKey, dependencyKey string) {
	if run.IdempotencyKey != "" && run.TriggeredBy != domain.TriggerEvent {
		return run.IdempotencyKey, ""
	}
	return "", run.Metadata["dependency_key"]
}

// dependencyConditionMet reports whether the run that decides a dependency ended
// the way the dependency asks.
func dependencyConditionMet(condition string, state domain.RunStateName) (bool, error) {
	switch condition {
	case "completed":
		return state == domain.RunStateCompleted, nil
	case "failed":
		return isFailureTerminalStatus(state), nil
	case "any":
		return state.IsFinal(), nil
	default:
		return false, fmt.Errorf("unknown dependency condition %q", condition)
	}
}

// ListRunsWithSatisfiedDependencies is AreJobDependenciesSatisfied for many runs
// in one statement. It returns the ids of the runs whose dependencies are all
// met, in the order given. A run with a dependency it cannot read is left out
// and reported, without holding back the others.
//
//nolint:gocognit,maintidx // Mirrors AreJobDependenciesSatisfied: one decision per dependency condition.
func (q *Queries) ListRunsWithSatisfiedDependencies(ctx context.Context, runs []domain.JobRun) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsWithSatisfiedDependencies")
	defer span.End()

	if len(runs) == 0 {
		return nil, nil
	}
	ids, jobIDs := make([]string, len(runs)), make([]string, len(runs))
	keys, dependencyKeys := make([]string, len(runs)), make([]string, len(runs))
	for i := range runs {
		ids[i], jobIDs[i] = runs[i].ID, runs[i].JobID
		keys[i], dependencyKeys[i] = dependencyPairing(&runs[i])
	}

	// One deciding run is read for each distinct job and key, however many runs
	// wait on it. Each branch keeps a predicate its index can serve.
	// state-ok: idx_runs_definition_created and idx_runs_idempotency find the runs of the job.
	//
	// run-kinds: job. The statement names the job.
	const latest = `
		SELECT r.state FROM runs r
		WHERE r.definition_id = k.depends_on_job_id
		  AND r.state IN ('completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter')`
	const newest = `
		ORDER BY r.finished_at DESC NULLS LAST, r.created_at DESC LIMIT 1`
	rows, err := q.db.Query(ctx, `
		WITH wanted AS (
			SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[])
				AS w(run_id, job_id, key, dependency_key)
		),
		checks AS (
			SELECT w.run_id, d.depends_on_job_id, d.condition, w.key, w.dependency_key
			FROM wanted w
			JOIN job_dependencies d ON d.job_id = w.job_id
		),
		keys AS (SELECT DISTINCT depends_on_job_id, key, dependency_key FROM checks),
		deciding AS (
			SELECT k.*, l.state FROM keys k CROSS JOIN LATERAL (`+latest+`
				AND r.idempotency_key = k.key`+newest+`) l
			WHERE k.key <> ''
			UNION ALL
			SELECT k.*, l.state FROM keys k CROSS JOIN LATERAL (`+latest+`
				AND r.metadata->>'dependency_key' = k.dependency_key`+newest+`) l
			WHERE k.key = '' AND k.dependency_key <> ''
			UNION ALL
			SELECT k.*, l.state FROM keys k CROSS JOIN LATERAL (`+latest+newest+`) l
			WHERE k.key = '' AND k.dependency_key = ''
		)
		SELECT c.run_id, c.condition, COALESCE(d.state, '')
		FROM checks c
		LEFT JOIN deciding d USING (depends_on_job_id, key, dependency_key)`,
		ids, jobIDs, keys, dependencyKeys)
	if err != nil {
		return nil, fmt.Errorf("list runs with satisfied dependencies: %w", err)
	}
	defer rows.Close()

	unmet := make(map[string]struct{})
	var unreadable []error
	for rows.Next() {
		var runID, condition, state string
		if err := rows.Scan(&runID, &condition, &state); err != nil {
			return nil, fmt.Errorf("list runs with satisfied dependencies scan: %w", err)
		}
		// No run of the job and key has ended yet.
		if state == "" {
			unmet[runID] = struct{}{}
			continue
		}
		met, err := dependencyConditionMet(condition, domain.RunStateName(state))
		if err != nil {
			unreadable = append(unreadable, fmt.Errorf("run %s: %w", runID, err))
		}
		if !met {
			unmet[runID] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list runs with satisfied dependencies rows: %w", err)
	}

	satisfied := make([]string, 0, len(runs))
	for _, id := range ids {
		if _, ok := unmet[id]; !ok {
			satisfied = append(satisfied, id)
		}
	}
	return satisfied, errors.Join(unreadable...)
}

func (q *Queries) findLatestTerminalDependencyRun(ctx context.Context, jobID, idempotencyKey, dependencyKey string) (*domain.JobRun, error) {
	// state-ok: idx_runs_definition_created and idx_runs_idempotency find the runs of the job.
	//
	// run-kinds: job. The statement names the job.
	baseQuery := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.definition_id = $1
		  AND r.state IN ('completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter')`

	args := []any{jobID}
	param := 2
	if idempotencyKey != "" {
		baseQuery += fmt.Sprintf(" AND r.idempotency_key = $%d", param)
		args = append(args, idempotencyKey)
	} else if dependencyKey != "" {
		baseQuery += fmt.Sprintf(" AND r.metadata->>'dependency_key' = $%d", param)
		args = append(args, dependencyKey)
	}

	baseQuery += " ORDER BY r.finished_at DESC NULLS LAST, r.created_at DESC LIMIT 1"

	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, baseQuery, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, err
	}
	return run, nil
}

func isFailureTerminalStatus(status domain.RunStateName) bool {
	return status.IsFailure() || status == domain.RunStateExpired
}
