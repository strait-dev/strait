package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
)

// A dead_letter run is visible while visible_until is NULL; masking sets it. The depth caps count
// visible runs, which idx_runs_dead_letter covers.

// DLQDepth returns the count of visible dead_letter runs for (projectID, jobID).
func (q *Queries) DLQDepth(ctx context.Context, projectID, jobID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DLQDepth")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs r
		WHERE r.project_id = $1 AND r.definition_id = $2 AND r.state = 'dead_letter' AND r.visible_until IS NULL
		  AND `+dlqNotReplayed,
		projectID, jobID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("dlq depth: %w", err)
	}
	return count, nil
}

// DLQDepthByProject aggregates all jobs in a project.
func (q *Queries) DLQDepthByProject(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DLQDepthByProject")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs r
		WHERE r.project_id = $1 AND r.state = 'dead_letter' AND r.visible_until IS NULL
		  AND `+dlqNotReplayed,
		projectID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("dlq depth by project: %w", err)
	}
	return count, nil
}

// MaskOldDLQRows soft-deletes up to `limit` dead_letter runs whose finished_at is older than
// `retention`. Used by the DLQ age-out archiver. A project that keeps dead letters for a number of
// days of its own sees them for at least that long.
func (q *Queries) MaskOldDLQRows(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MaskOldDLQRows")
	defer span.End()

	if limit <= 0 {
		limit = 1000
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE runs SET visible_until = now()
		WHERE id IN (
			SELECT r.id FROM runs r
			LEFT JOIN project_settings s ON s.project_id = r.project_id
			WHERE r.state = 'dead_letter' AND r.visible_until IS NULL AND r.finished_at < $1
			  AND (s.retention_dead_letter_days IS NULL
			       OR r.finished_at < now() - make_interval(days => s.retention_dead_letter_days))
			ORDER BY r.finished_at
			LIMIT $2
		) AND state = 'dead_letter' AND visible_until IS NULL`,
		time.Now().UTC().Add(-retention), limit)
	if err != nil {
		return 0, fmt.Errorf("mask old dlq rows: %w", err)
	}
	return tag.RowsAffected(), nil
}

// OldestUnmaskedDLQAge returns the age in seconds of the oldest visible
// dead_letter row (finished_at). Returns 0 if no visible DLQ rows exist.
// The DLQ age gauge feeds this into Grafana so alerts fire when age-out
// falls behind.
func (q *Queries) OldestUnmaskedDLQAge(ctx context.Context) (float64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OldestUnmaskedDLQAge")
	defer span.End()
	var age float64
	err := q.db.QueryRow(ctx, `
		SELECT COALESCE(extract(epoch FROM now() - min(finished_at)), 0)
		FROM runs r
		WHERE r.state = 'dead_letter' AND r.visible_until IS NULL AND `+dlqNotReplayed).Scan(&age)
	if err != nil {
		return 0, fmt.Errorf("oldest unmasked dlq age: %w", err)
	}
	return age, nil
}

// MaskOldestDLQRow soft-deletes the single oldest dead_letter run for
// (projectID, jobID) and returns its id, or "" when there is none. Used by the
// drop_oldest overflow policy to make room for a new failure without letting
// the DLQ grow unbounded.
func (q *Queries) MaskOldestDLQRow(ctx context.Context, projectID, jobID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MaskOldestDLQRow")
	defer span.End()

	var id string
	err := q.db.QueryRow(ctx, `
		UPDATE runs SET visible_until = now()
		WHERE id = (
			SELECT r.id FROM runs r
			WHERE r.project_id = $1 AND r.definition_id = $2 AND r.state = 'dead_letter' AND r.visible_until IS NULL
			  AND `+dlqNotReplayed+`
			ORDER BY r.finished_at
			LIMIT 1
			FOR UPDATE
		)
		RETURNING id`, projectID, jobID).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("mask oldest dlq row: %w", err)
	}
	return id, nil
}

// DLQScope names the dead-letter queue a run enters: its job's, inside its project's.
type DLQScope struct {
	ProjectID string
	JobID     string
}

// DLQCounts holds the visible dead_letter runs of a set of jobs and of their projects.
type DLQCounts struct {
	Jobs     map[DLQScope]int
	Projects map[string]int
}

// DLQDepths is DLQDepth and DLQDepthByProject for many scopes in one statement.
func (q *Queries) DLQDepths(ctx context.Context, scopes []DLQScope) (DLQCounts, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DLQDepths")
	defer span.End()

	counts := DLQCounts{Jobs: make(map[DLQScope]int), Projects: make(map[string]int)}
	if len(scopes) == 0 {
		return counts, nil
	}
	distinct := lo.Uniq(scopes)
	projects := make([]string, len(distinct))
	jobs := make([]string, len(distinct))
	for i, scope := range distinct {
		projects[i], jobs[i] = scope.ProjectID, scope.JobID
	}
	rows, err := q.db.Query(ctx, `
		WITH scopes AS (
			SELECT s.project, s.job, NULLIF(s.project, '')::uuid AS project_id, NULLIF(s.job, '')::uuid AS job_id
			FROM unnest($1::text[], $2::text[]) AS s(project, job)
		)
		SELECT s.project, s.job, (
			SELECT count(*) FROM runs r
			WHERE r.project_id = s.project_id AND r.definition_id = s.job_id AND r.state = 'dead_letter' AND r.visible_until IS NULL
			  AND `+dlqNotReplayed+`)
		FROM scopes s
		UNION ALL
		SELECT p.project, NULL, (
			SELECT count(*) FROM runs r
			WHERE r.project_id = p.project_id AND r.state = 'dead_letter' AND r.visible_until IS NULL
			  AND `+dlqNotReplayed+`)
		FROM (SELECT DISTINCT project, project_id FROM scopes) p`,
		projects, jobs,
	)
	if err != nil {
		return DLQCounts{}, fmt.Errorf("dlq depths: %w", err)
	}
	var (
		project string
		job     *string
		count   int
	)
	if _, err := pgx.ForEachRow(rows, []any{&project, &job, &count}, func() error {
		if job == nil {
			counts.Projects[project] = count
		} else {
			counts.Jobs[DLQScope{ProjectID: project, JobID: *job}] = count
		}
		return nil
	}); err != nil {
		return DLQCounts{}, fmt.Errorf("dlq depths: %w", err)
	}
	return counts, nil
}

// MaskDLQOverflow soft-deletes, for each scope, its oldest visible dead_letter runs, up to the
// number given for it, and returns how many it masked.
func (q *Queries) MaskDLQOverflow(ctx context.Context, drop map[DLQScope]int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MaskDLQOverflow")
	defer span.End()

	if len(drop) == 0 {
		return 0, nil
	}
	projects := make([]string, 0, len(drop))
	jobs := make([]string, 0, len(drop))
	limits := make([]int32, 0, len(drop))
	for scope, n := range drop {
		projects = append(projects, scope.ProjectID)
		jobs = append(jobs, scope.JobID)
		limits = append(limits, int32(min(n, math.MaxInt32))) //nolint:gosec // bounded by min.
	}
	// The choice is materialized: a limited, locking subquery joined straight to the update can be
	// rescanned, and each rescan would pick further rows.
	tag, err := q.db.Exec(ctx, `
		WITH chosen AS MATERIALIZED (
			SELECT oldest.id
			FROM unnest($1::text[], $2::text[], $3::int[]) AS s(project, job, n)
			CROSS JOIN LATERAL (
				SELECT r.id FROM runs r
				WHERE r.project_id = NULLIF(s.project, '')::uuid AND r.definition_id = NULLIF(s.job, '')::uuid
				  AND r.state = 'dead_letter' AND r.visible_until IS NULL AND `+dlqNotReplayed+`
				ORDER BY r.finished_at, r.id
				LIMIT s.n
				FOR UPDATE OF r
			) oldest
		)
		UPDATE runs SET visible_until = now()
		FROM chosen
		WHERE runs.id = chosen.id AND runs.state = 'dead_letter' AND runs.visible_until IS NULL`,
		projects, jobs, limits)
	if err != nil {
		return 0, fmt.Errorf("mask dlq overflow: %w", err)
	}
	return tag.RowsAffected(), nil
}
