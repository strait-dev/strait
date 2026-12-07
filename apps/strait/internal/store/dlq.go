package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ReplayDeadLetterRunWithAudit atomically (a) CASes a dead-letter run
// back to queued, (b) marks the original row's replayed_run_id for
// lineage, and (c) writes the supplied audit event. All three writes
// share a single transaction so a crash midway cannot leave half-applied
// state (the prior sequential path could leave the run queued without an
// audit row when the final CreateAuditEvent failed).
//
// The caller pre-builds the audit row (actor, action, resource, project)
// before entering the transaction; this helper fills in the before/after
// details payload using the CAS result. Returns ErrRunNotFound when the
// row does not exist and ErrRunConflict when the row exists but is not in
// dead_letter status or already carries a replayed_run_id.
func (q *Queries) ReplayDeadLetterRunWithAudit(ctx context.Context, runID string, audit *domain.AuditEvent) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayDeadLetterRunWithAudit")
	defer span.End()

	if audit == nil {
		return nil, fmt.Errorf("replay dlq with audit: audit event is required")
	}

	_, ok := q.db.(TxBeginner)
	if !ok {
		return nil, fmt.Errorf("replay dlq with audit: db does not support transactions")
	}

	var result *domain.JobRun
	err := q.withTx(ctx, func(txQ *Queries) error {
		run, err := txQ.ReplayDeadLetterRun(ctx, runID)
		if err != nil {
			return err
		}

		if err := txQ.MarkRunReplayed(ctx, runID, run.ID); err != nil {
			return fmt.Errorf("mark run replayed: %w", err)
		}

		details := map[string]any{
			"run_id": runID,
			"before": map[string]any{"status": domain.RunStateDeadLetter},
			"after":  map[string]any{"status": run.Status, "replayed_run_id": run.ID},
		}
		raw, mErr := json.Marshal(details)
		if mErr != nil {
			return fmt.Errorf("marshal audit details: %w", mErr)
		}
		audit.Details = raw
		if audit.ResourceID == "" {
			audit.ResourceID = runID
		}
		if audit.ResourceType == "" {
			audit.ResourceType = "job_run"
		}
		// Derive project id from the CAS result so callers don't have to
		// pre-load the run just to populate the audit envelope.
		if audit.ProjectID == "" {
			audit.ProjectID = run.ProjectID
		}

		if err := txQ.CreateAuditEvent(ctx, audit); err != nil {
			return fmt.Errorf("create audit event: %w", err)
		}

		result = run
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("replay dlq with audit: %w", err)
	}
	return result, nil
}

// DLQ admin helpers power the /v1/admin/dlq HTTP endpoints. Listing and
// replay reuse the existing ListDeadLetterRuns / ReplayDeadLetterRun
// helpers on Queries; this file adds the mutations that did not previously
// have dedicated entry points (unmask + purge).

// ListDeadLetterRuns lists the project's dead_letter runs, newest first.
func (q *Queries) ListDeadLetterRuns(ctx context.Context, projectID string, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeadLetterRuns")
	defer span.End()

	if limit <= 0 {
		limit = 50
	}
	// Nullable cursor predicate: one cached plan with or without a cursor.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.project_id = $1
		  AND r.state = 'dead_letter'
		  AND ($2::timestamptz IS NULL OR r.created_at < $2::timestamptz)
		ORDER BY r.created_at DESC
		LIMIT $3`
	return q.queryRuns(ctx, "list dead letter runs", query, projectID, cursor, limit)
}

// ListDeadLetterRunsFiltered is the filtered counterpart to
// ListDeadLetterRuns. Both jobID and masked are optional; when masked is
// non-nil it selects masked (true) vs visible (false) runs (masked ==
// visible_until IS NOT NULL). Pushing the filter into SQL keeps pagination
// honest: client-side filtering of a single page would under-report results
// that live on earlier pages.
func (q *Queries) ListDeadLetterRunsFiltered(ctx context.Context, projectID string, jobID *string, masked *bool, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeadLetterRunsFiltered")
	defer span.End()

	if limit <= 0 {
		limit = 50
	}
	// Callers pass either nil or a pointer to an empty string when the job
	// filter is absent.
	var jobArg any
	if jobID != nil && *jobID != "" {
		jobArg = *jobID
	}

	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.project_id = $1
		  AND r.state = 'dead_letter'
		  AND ($2::uuid IS NULL OR r.definition_id = $2::uuid)
		  AND ($3::bool IS NULL OR (r.visible_until IS NOT NULL) = $3::bool)
		  AND ($4::timestamptz IS NULL OR r.created_at < $4::timestamptz)
		ORDER BY r.created_at DESC
		LIMIT $5`
	return q.queryRuns(ctx, "list dead letter runs filtered", query, projectID, jobArg, masked, cursor, limit)
}

// reopenDeadLetterRun puts a dead_letter run back in the queue in place, with
// its attempts and failure cleared. The move table has no way out of
// dead_letter, so this replay path is the only caller that may leave it, and it
// only applies to a run that is still dead_letter.
func (q *Queries) reopenDeadLetterRun(ctx context.Context, runID string) error {
	reopened, err := q.moveRun(ctx, runID, domain.RunStateDeadLetter, domain.RunStateQueued, map[string]any{
		"attempt":       1,
		"error":         "",
		"started_at":    nil,
		"finished_at":   nil,
		"next_retry_at": nil,
	}, nil)
	if err != nil {
		return fmt.Errorf("reopen dead letter run: %w", err)
	}
	if reopened {
		return nil
	}
	current, _, _, err := q.currentRunMutableState(ctx, runID)
	if err != nil {
		return fmt.Errorf("reopen dead letter run: load status: %w", err)
	}
	if current == domain.RunStateQueued {
		return nil // a concurrent replay already queued it
	}
	// The state matched, so the move was refused for its project.
	if current == domain.RunStateDeadLetter {
		return fmt.Errorf("%w: run %s", ErrProjectNotFound, runID)
	}
	return fmt.Errorf("%w: run %s has status %s, expected dead_letter", ErrRunConflict, runID, current)
}

// ReplayDeadLetterRun queues a dead_letter run again.
func (q *Queries) ReplayDeadLetterRun(ctx context.Context, runID string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayDeadLetterRun")
	defer span.End()

	current, _, _, err := q.currentRunMutableState(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRunNotFound
		}
		return nil, fmt.Errorf("replay dead letter run: load status: %w", err)
	}
	if current != domain.RunStateDeadLetter {
		return nil, fmt.Errorf("%w: run %s has status %s, expected dead_letter", ErrRunConflict, runID, current)
	}

	if err := q.reopenDeadLetterRun(ctx, runID); err != nil {
		return nil, fmt.Errorf("replay dead letter run: %w", err)
	}
	return q.GetRun(ctx, runID)
}

func (q *Queries) BulkReplayDeadLetterRuns(ctx context.Context, runIDs []string, projectID string, limit int) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BulkReplayDeadLetterRuns")
	defer span.End()

	if len(runIDs) == 0 && projectID == "" {
		return nil, fmt.Errorf("at least one run id or project_id is required")
	}
	if len(runIDs) > 0 && projectID != "" {
		return nil, fmt.Errorf("provide either run_ids or project_id, not both")
	}

	idsToReplay := runIDs
	if len(idsToReplay) == 0 {
		if limit <= 0 {
			limit = 100
		}
		query := `
			SELECT id FROM runs
			WHERE project_id = $1 AND state = 'dead_letter'
			ORDER BY created_at
			LIMIT $2`
		rows, err := q.db.Query(ctx, query, projectID, limit)
		if err != nil {
			return nil, fmt.Errorf("select dead letter runs for bulk replay: %w", err)
		}
		defer rows.Close()

		idsToReplay = make([]string, 0, limit)
		for rows.Next() {
			var runID string
			if scanErr := rows.Scan(&runID); scanErr != nil {
				return nil, fmt.Errorf("scan dead letter run id for bulk replay: %w", scanErr)
			}
			idsToReplay = append(idsToReplay, runID)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate dead letter run ids for bulk replay: %w", err)
		}
	}

	replayed := make([]domain.JobRun, 0, len(idsToReplay))
	replayRuns := func(runQ *Queries) error {
		for _, runID := range idsToReplay {
			run, err := runQ.GetRun(ctx, runID)
			if err != nil {
				if errors.Is(err, ErrRunNotFound) {
					continue
				}
				return fmt.Errorf("get run %s for bulk replay: %w", runID, err)
			}
			if run.Status != domain.RunStateDeadLetter {
				continue
			}

			if err := runQ.reopenDeadLetterRun(ctx, runID); err != nil {
				return fmt.Errorf("replay run %s: %w", runID, err)
			}

			updatedRun, err := runQ.GetRun(ctx, runID)
			if err != nil {
				return fmt.Errorf("get replayed run %s: %w", runID, err)
			}
			replayed = append(replayed, *updatedRun)
		}

		return nil
	}

	if _, ok := q.db.(TxBeginner); ok {
		if err := q.withTx(ctx, replayRuns); err != nil {
			return nil, fmt.Errorf("bulk replay dead letter runs transaction: %w", err)
		}
	} else {
		if err := replayRuns(q); err != nil {
			return nil, err
		}
	}

	if len(replayed) == 0 {
		return nil, fmt.Errorf("no dead_letter runs available for replay")
	}

	return replayed, nil
}

// DLQJobDepth represents the dead-letter queue depth for a single job.
type DLQJobDepth struct {
	JobID             string
	WebhookURL        string
	DLQCount          int
	DLQAlertThreshold int
}

// ListDLQDepthByJob lists the jobs whose dead_letter runs reached their alert threshold.
func (q *Queries) ListDLQDepthByJob(ctx context.Context) ([]DLQJobDepth, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDLQDepthByJob")
	defer span.End()

	query := `
		SELECT r.definition_id, COALESCE(j.webhook_url, ''), count(*) AS dlq_count, j.dlq_alert_threshold
		FROM runs r
		JOIN jobs j ON j.id = r.definition_id
		WHERE r.state = 'dead_letter'
		  AND j.dlq_alert_threshold IS NOT NULL
		GROUP BY r.definition_id, j.webhook_url, j.dlq_alert_threshold
		HAVING count(*) >= j.dlq_alert_threshold`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list dlq depth by job: %w", err)
	}
	defer rows.Close()

	var results []DLQJobDepth
	for rows.Next() {
		var d DLQJobDepth
		if err := rows.Scan(&d.JobID, &d.WebhookURL, &d.DLQCount, &d.DLQAlertThreshold); err != nil {
			return nil, fmt.Errorf("scan dlq depth: %w", err)
		}
		results = append(results, d)
	}
	return results, rows.Err()
}

// deadLetterConflict explains why a dead_letter-only write matched no row.
func (q *Queries) deadLetterConflict(ctx context.Context, op, runID string) error {
	status, _, _, err := q.currentRunMutableState(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRunNotFound
		}
		return fmt.Errorf("%s: disambiguate: %w", op, err)
	}
	return fmt.Errorf("%w: run %s has status %s, expected dead_letter", ErrRunConflict, runID, status)
}

// UnmaskDLQRun clears visible_until on a dead-letter run so it is no
// longer hidden by the DLQ age-out process. The run must already be in
// dead_letter status; otherwise ErrRunConflict is returned. Returns
// ErrRunNotFound if the run does not exist.
func (q *Queries) UnmaskDLQRun(ctx context.Context, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UnmaskDLQRun")
	defer span.End()

	tag, err := q.db.Exec(ctx,
		`UPDATE runs SET visible_until = NULL WHERE id = $1 AND state = 'dead_letter'`, runID)
	if err != nil {
		return fmt.Errorf("unmask dlq run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return q.deadLetterConflict(ctx, "unmask dlq run", runID)
	}
	return nil
}

// PurgeDLQRun hard-deletes a dead-letter run. Requires the caller to
// already hold the dlq:purge scope. Returns ErrRunNotFound if the run
// does not exist and ErrRunConflict if it is not in dead_letter status.
func (q *Queries) PurgeDLQRun(ctx context.Context, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PurgeDLQRun")
	defer span.End()

	var purged int64
	query := runDeleteSQL(`SELECT id FROM runs WHERE id = $1 AND state = 'dead_letter' FOR UPDATE`)
	if err := q.db.QueryRow(ctx, query, runID).Scan(&purged); err != nil {
		return fmt.Errorf("purge dlq run: %w", err)
	}
	if purged == 0 {
		return q.deadLetterConflict(ctx, "purge dlq run", runID)
	}
	return nil
}

// MarkRunReplayed sets replayed_run_id on an original dead-letter run to
// record the lineage of a replay. Called by the admin DLQ replay handler
// after a successful re-enqueue. replayedByRunID may equal originalRunID
// when the existing ReplayDeadLetterRun behavior reuses the same run ID.
//
// Stamp-once semantics: the WHERE clause guards on replayed_run_id IS
// NULL so a second call cannot overwrite the first replay's lineage.
// Status is not part of the guard because ReplayDeadLetterRun has
// already CAS'd the row out of dead_letter by the time this runs.
//
// Returns ErrRunNotFound when the row does not exist, and
// ErrRunConflict when the row exists but already carries a
// replayed_run_id (out-of-order or duplicate call).
func (q *Queries) MarkRunReplayed(ctx context.Context, originalRunID, replayedByRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkRunReplayed")
	defer span.End()

	var id string
	err := q.db.QueryRow(ctx,
		`UPDATE runs SET replayed_run_id = $1 WHERE id = $2 AND replayed_run_id IS NULL RETURNING id`,
		replayedByRunID, originalRunID,
	).Scan(&id)
	if err == nil {
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("mark run replayed: %w", err)
	}

	// Disambiguate: row absent vs already stamped.
	var existing *string
	loadErr := q.db.QueryRow(ctx, `SELECT replayed_run_id FROM runs WHERE id = $1`, originalRunID).Scan(&existing)
	if loadErr != nil {
		if errors.Is(loadErr, pgx.ErrNoRows) {
			return ErrRunNotFound
		}
		return fmt.Errorf("mark run replayed: disambiguate: %w", loadErr)
	}
	return fmt.Errorf("%w: run %s already has replayed_run_id set", ErrRunConflict, originalRunID)
}
