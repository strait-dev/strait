package queue

import (
	"context"
	"fmt"

	"strait/internal/dbscan"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
)

type pgQueCandidate struct {
	Message pgQueMessage
	Event   pgQueReadyEvent
}

type pgQueClaimFilter struct {
	ProjectID     string
	ExecutionMode domain.ExecutionMode
	WorkerRefs    []domain.WorkerQueueRef
	workerRefArgs pgQueWorkerRefArgs
}

// pgQueClaimResult is what one claim did with the ready events it was given.
// Events in neither list are stale: their run left the generation they name.
type pgQueClaimResult struct {
	// Claimed are the runs this claim moved to running, highest priority first.
	Claimed []domain.JobRun
	// Waiting are the events whose run is still queued: over the limit asked
	// for, over a concurrency limit, not due, or outside the caller's filter.
	Waiting []pgQueCandidate
}

// batchSender is implemented by pgxpool.Pool and pgx.Tx. The statements of one
// batch travel in one round trip and run in one transaction.
type batchSender interface {
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// The advisory locks of the jobs with a concurrency limit are taken in their
// own statement before the claim statement runs. A statement reads the snapshot
// it took when it started, so a lock taken inside the claim statement would be
// granted after a competing claim committed, while the statement still counted
// the slots from before that commit and admitted a run over the limit. The
// locks are taken in job id order so two claims never wait on each other.
const pgQueLockLimitedJobsSQL = `
	SELECT pg_advisory_xact_lock(hashtextextended(limited.definition_id::text, 0))
	FROM (
		SELECT DISTINCT r.definition_id
		FROM runs r
		JOIN jobs j ON j.id = r.definition_id
		WHERE r.id = ANY($1::uuid[])
		  AND (COALESCE(j.max_concurrency, 0) > 0 OR COALESCE(j.max_concurrency_per_key, 0) > 0)
		ORDER BY r.definition_id
	) limited`

// pgQueClaimSQL wins runs with a compare-and-set: a run is claimed only while it
// is queued at the generation its ready event names. The rows are locked in id
// order, so two processes handed the same batch wait for each other instead of
// deadlocking, and the second finds the run running and takes nothing.
var pgQueClaimSQL = `
WITH input AS (
	SELECT * FROM unnest($1::uuid[], $2::bigint[]) WITH ORDINALITY AS u(id, generation, ord)
),
eligible AS (
	SELECT DISTINCT ON (r.id)
	       r.id, r.ready_generation, r.definition_id, r.concurrency_key, r.priority, r.created_at,
	       COALESCE(j.max_concurrency, 0) AS job_limit,
	       COALESCE(j.max_concurrency_per_key, 0) AS key_limit
	FROM input i
	JOIN runs r ON r.id = i.id AND r.ready_generation = i.generation AND r.state = 'queued'
	JOIN jobs j ON j.id = r.definition_id
	WHERE j.enabled AND NOT j.paused
	  AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())
	  AND (r.deadline_at IS NULL OR r.deadline_at > now())
	  AND (r.expires_at IS NULL OR r.expires_at > now() OR NOT ` + store.RunNeverStarted("r") + `)
	  AND r.execution_mode = $4::text
	  AND ($5::text = '' OR r.project_id = NULLIF($5::text, '')::uuid)
	  AND ($4::text <> 'worker' OR EXISTS (
	      SELECT 1
	      FROM unnest($6::uuid[], $7::text[], $8::text[]) AS wq(project_id, queue_name, environment_id)
	      WHERE wq.project_id = r.project_id
	        AND wq.queue_name = r.queue_name
	        AND (wq.environment_id = '' OR r.environment_id = NULLIF(wq.environment_id, '')::uuid)
	  ))
	ORDER BY r.id
),
slots AS (
	SELECT s.definition_id, COALESCE(s.concurrency_key, '') AS concurrency_key, count(*) AS active
	FROM run_slots s
	WHERE s.definition_id IN (SELECT definition_id FROM eligible WHERE job_limit > 0 OR key_limit > 0)
	GROUP BY 1, 2
),
ranked AS (
	SELECT e.*,
	       COALESCE((SELECT sum(s.active) FROM slots s WHERE s.definition_id = e.definition_id), 0) AS job_active,
	       COALESCE((SELECT s.active FROM slots s
	                 WHERE s.definition_id = e.definition_id
	                   AND s.concurrency_key = COALESCE(e.concurrency_key, '')), 0) AS key_active,
	       row_number() OVER (PARTITION BY e.definition_id, e.concurrency_key
	                          ORDER BY e.priority DESC, e.created_at, e.id) AS key_rank
	FROM eligible e
),
-- The job limit ranks only the runs their key limit admits: a run held back by
-- its key must not use up a job place another key could take.
key_admitted AS (
	SELECT k.*,
	       row_number() OVER (PARTITION BY k.definition_id
	                          ORDER BY k.priority DESC, k.created_at, k.id) AS job_rank
	FROM ranked k
	WHERE k.key_limit <= 0 OR COALESCE(k.concurrency_key, '') = '' OR k.key_rank <= k.key_limit - k.key_active
),
picked AS (
	SELECT id, ready_generation
	FROM key_admitted
	WHERE job_limit <= 0 OR job_rank <= job_limit - job_active
	ORDER BY priority DESC, created_at, id
	LIMIT $3
),
locked AS (
	SELECT r.id
	FROM runs r
	JOIN picked p ON p.id = r.id
	WHERE r.state = 'queued' AND r.ready_generation = p.ready_generation
	ORDER BY r.id
	FOR UPDATE OF r
),
moved AS (
	UPDATE runs r SET
		state = 'running', started_at = now(), finished_at = NULL, next_retry_at = NULL,
		` + store.RunTimelineSet + `
	FROM locked l
	WHERE r.id = l.id AND r.state = 'queued'
	RETURNING old.state AS from_state, r.*
)` + store.RunMoveEffects("$9::interval") + `
SELECT ` + store.RunColumns("m", "now()") + `, m.ready_generation
FROM moved m
ORDER BY m.priority DESC, m.created_at, m.id`

const pgQueStillQueuedSQL = `
	SELECT r.id, r.ready_generation
	FROM runs r
	WHERE r.id = ANY($1::uuid[]) AND r.state = 'queued'`

// claimBatch claims up to limit of the runs the candidates name, in one round
// trip.
func (q *PgQueQueue) claimBatch(ctx context.Context, candidates []pgQueCandidate, limit int, filter pgQueClaimFilter) (pgQueClaimResult, error) {
	if len(candidates) == 0 || limit <= 0 {
		return pgQueClaimResult{Waiting: candidates}, nil
	}
	sender, ok := q.db.(batchSender)
	if !ok {
		return pgQueClaimResult{}, fmt.Errorf("pgque claim runs: db does not support batches")
	}

	runIDs := make([]string, len(candidates))
	generations := make([]int64, len(candidates))
	for i, candidate := range candidates {
		runIDs[i] = candidate.Event.RunID
		generations[i] = candidate.Event.Generation
	}
	workerArgs := filter.workerArgs()

	var batch pgx.Batch
	batch.Queue(pgQueLockLimitedJobsSQL, runIDs)
	batch.Queue(pgQueClaimSQL,
		runIDs,
		generations,
		limit,
		string(filter.ExecutionMode),
		filter.ProjectID,
		workerArgs.ProjectIDs,
		workerArgs.QueueNames,
		workerArgs.EnvironmentIDs,
		q.cfg.Lease,
	)
	batch.Queue(pgQueStillQueuedSQL, runIDs)

	results := sender.SendBatch(ctx, &batch)
	claimed, queued, err := readClaimResults(results, limit)
	// The claim commits when the batch closes, so a close error means no run
	// was claimed.
	if closeErr := results.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("commit: %w", closeErr)
	}
	if err != nil {
		return pgQueClaimResult{}, fmt.Errorf("pgque claim runs: %w", err)
	}

	return pgQueClaimResult{Claimed: claimed, Waiting: waitingCandidates(candidates, claimed, queued)}, nil
}

func readClaimResults(results pgx.BatchResults, limit int) ([]domain.JobRun, map[string]int64, error) {
	if _, err := results.Exec(); err != nil {
		return nil, nil, fmt.Errorf("lock limited jobs: %w", err)
	}

	rows, err := results.Query()
	if err != nil {
		return nil, nil, fmt.Errorf("claim: %w", err)
	}
	claimed := make([]domain.JobRun, 0, limit)
	for rows.Next() {
		run, err := dbscan.ScanClaimedRun(rows)
		if err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("claim scan: %w", err)
		}
		claimed = append(claimed, *run)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("claim rows: %w", err)
	}

	rows, err = results.Query()
	if err != nil {
		return nil, nil, fmt.Errorf("queued runs: %w", err)
	}
	defer rows.Close()
	queued := map[string]int64{}
	for rows.Next() {
		var runID string
		var generation int64
		if err := rows.Scan(&runID, &generation); err != nil {
			return nil, nil, fmt.Errorf("queued runs scan: %w", err)
		}
		queued[runID] = generation
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("queued runs rows: %w", err)
	}
	return claimed, queued, nil
}

// waitingCandidates keeps the events of runs that are still queued at the
// generation the event names, one per run.
func waitingCandidates(candidates []pgQueCandidate, claimed []domain.JobRun, queued map[string]int64) []pgQueCandidate {
	taken := make(map[string]struct{}, len(claimed))
	for _, run := range claimed {
		taken[run.ID] = struct{}{}
	}
	var waiting []pgQueCandidate
	for _, candidate := range candidates {
		runID := candidate.Event.RunID
		if _, ok := taken[runID]; ok {
			continue
		}
		if generation, ok := queued[runID]; !ok || generation != candidate.Event.Generation {
			continue
		}
		taken[runID] = struct{}{}
		waiting = append(waiting, candidate)
	}
	return waiting
}
