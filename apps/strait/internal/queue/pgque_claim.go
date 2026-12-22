package queue

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"

	"strait/internal/dbscan"
	"strait/internal/domain"
	"strait/internal/store"
)

type pgQueCandidate struct {
	Message pgQueMessage
	Event   pgQueReadyEvent
	// The run's priority, age and project, read when its batch is put in claim order.
	priority  int
	createdAt int64 // Unix microseconds
	projectID string
	// turn is the round in which the run's project takes it; see takeTurns.
	turn int32
	// early says the run was found ahead of its event, which is still to be read.
	early bool
}

// ordered reports whether the event has a place in the claim order of its batch.
func (c *pgQueCandidate) ordered() bool { return c.createdAt != 0 }

type pgQueClaimFilter struct {
	ProjectID     string
	ExecutionMode domain.ExecutionMode
	WorkerRefs    []domain.WorkerQueueRef
	workerRefArgs pgQueWorkerRefArgs
}

// pgQueClaimResult is what one claim did with the ready events it was given.
// Events in neither list are done with: their run left the generation they name,
// or the claim parked it.
type pgQueClaimResult struct {
	// Claimed are the runs this claim moved to running, highest priority first.
	Claimed []domain.JobRun
	// Waiting are the events whose run is still queued and can be claimed later:
	// over the limit asked for, not due, or outside the caller's filter.
	Waiting []pgQueCandidate
	// Lost counts the events that found their run no longer queued at their generation. When
	// nothing was claimed either, another process most likely claimed from the same batch at
	// the same moment.
	Lost int
	// Parked counts the runs their job had no room for.
	Parked int64
	// ParkErr is why blocked runs could not be parked. The claim is committed
	// either way, and the runs stay in Waiting.
	ParkErr error
}

// queuedRun is a candidate's run that the claim left queued.
type queuedRun struct {
	Generation int64
	ProjectID  string
	// CanBlock says its job has a concurrency limit or takes no runs, so the
	// run may have to be parked.
	CanBlock bool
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
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const pgQueLockLimitedJobsSQL = `
	SELECT pg_advisory_xact_lock(hashtextextended(limited.definition_id::text, 0))
	FROM (
		SELECT DISTINCT r.definition_id
		FROM runs r
		CROSS JOIN ` + runDefinition + `
		WHERE r.id = ANY($1::uuid[])
		  AND (COALESCE(j.max_concurrency, 0) > 0 OR COALESCE(j.max_concurrency_per_key, 0) > 0)
		ORDER BY r.definition_id
	) limited`

// runDefinition joins to the claim's row r what decides whether its runs may start and how many at
// once: the job, or the workflow of a workflow run. A workflow has no pause, and a disabled workflow
// keeps the runs it pinned, so it always takes runs; its max_concurrency and max_concurrency_per_key
// park and release its runs on the same path as a job's (pgQueParkSQL, queue_release_parked). A run of
// either kind with no definition row finds none, as the join on jobs did.
const runDefinition = `LATERAL (
		SELECT j.id, j.enabled, j.paused, j.max_concurrency, j.max_concurrency_per_key
		FROM jobs j WHERE j.id = r.definition_id AND r.kind <> 'workflow'
		UNION ALL
		SELECT w.id, true, false, w.max_concurrency, w.max_concurrency_per_key
		FROM workflows w WHERE w.id = r.definition_id AND r.kind = 'workflow'
	) j`

// pgQueClaimSQL wins runs with a compare-and-set: a run is claimed only while it
// is queued at the generation its ready event names. The rows are locked in id
// order, so two processes handed the same batch wait for each other instead of
// deadlocking, and the second finds the run running, takes nothing and goes on with the
// next slice.
//
// The state is a check on the run the id finds, and IS TRUE keeps it one. Written as a plain
// condition it lets the planner read every unfinished run through idx_runs_live instead of looking
// the ids up, which is as cheap while few are unfinished. Postgres keeps the plan of a prepared
// statement, so a claim planned on an idle database read the whole backlog each time there was one.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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
	JOIN runs r ON r.id = i.id AND r.ready_generation = i.generation AND (r.state = 'queued') IS TRUE
	LEFT JOIN ` + runDefinition + ` ON true
	WHERE (j.enabled AND NOT j.paused) IS TRUE
	  AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())
	  AND (r.deadline_at IS NULL OR r.deadline_at > now())
	  AND (r.expires_at IS NULL OR r.expires_at > now() OR NOT ` + store.RunNeverStarted("r") + `)
	  AND r.dispatch_mode = $4::text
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
	WHERE (r.state = 'queued') IS TRUE AND r.ready_generation = p.ready_generation
	ORDER BY r.id
	FOR UPDATE OF r
),
moved AS (
	UPDATE runs r SET
		state = 'running', started_at = now(), finished_at = NULL, next_retry_at = NULL
	FROM locked l
	WHERE r.id = l.id AND (r.state = 'queued') IS TRUE
	RETURNING old.state AS from_state, old.next_retry_at AS was_due_at, r.*
)` + store.RunClaimEffects("$9::interval") + `,
run_unparked AS (DELETE FROM run_parked p USING moved m WHERE p.run_id = m.id RETURNING p.run_id, p.released_at)
SELECT ` + store.RunColumns("m", "now()") + `, m.ready_generation, m.kind,
       NOT EXISTS (SELECT 1 FROM cost_budgets b WHERE b.project_id = m.project_id)
       AND NOT EXISTS (SELECT 1 FROM cost_budgets b WHERE b.org_id = (SELECT p.org_id FROM projects p WHERE p.id = m.project_id)),
       now() - GREATEST(m.queued_at, m.was_due_at, u.released_at)
FROM moved m
LEFT JOIN run_unparked u ON u.run_id = m.id
ORDER BY m.priority DESC, m.created_at, m.id`

// Runs left queued by a job that has no room for them, or takes no runs, are
// parked: their events are acked, and the transaction that makes room sends them
// again (queue_release_parked). Parking and releasing take the job's park lock,
// and the lock is taken in its own statement so the park reads the slots and the
// job as the last release left them. A job paused after the lock statement ran
// is parked without the lock, which the reconciler's release makes good.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const pgQueLockParkingJobsSQL = `
	SELECT pg_advisory_xact_lock(queue_park_lock_key(blocking.definition_id))
	FROM (
		SELECT DISTINCT r.definition_id
		FROM runs r
		CROSS JOIN ` + runDefinition + `
		WHERE r.id = ANY($1::uuid[]) AND r.state = 'queued'
		  AND (NOT j.enabled OR j.paused
		       OR COALESCE(j.max_concurrency, 0) > 0 OR COALESCE(j.max_concurrency_per_key, 0) > 0)
		ORDER BY r.definition_id
	) blocking`

// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const pgQueParkSQL = `
	WITH queued AS (
		SELECT DISTINCT ON (r.id)
		       r.id, r.project_id, r.environment_id, r.definition_id, COALESCE(r.concurrency_key, '') AS concurrency_key,
		       r.ready_generation, r.priority, r.created_at, i.payload,
		       NOT j.enabled OR j.paused AS stopped,
		       COALESCE(j.max_concurrency, 0) AS job_limit,
		       COALESCE(j.max_concurrency_per_key, 0) AS key_limit
		FROM unnest($1::uuid[], $2::bigint[], $3::text[]) AS i(id, generation, payload)
		JOIN runs r ON r.id = i.id AND r.ready_generation = i.generation AND r.state = 'queued'
		CROSS JOIN ` + runDefinition + `
		WHERE r.next_retry_at IS NULL OR r.next_retry_at <= now()
		ORDER BY r.id
	),
	key_slots AS (
		SELECT s.definition_id, COALESCE(s.concurrency_key, '') AS concurrency_key, count(*) AS active
		FROM run_slots s
		WHERE s.definition_id IN (SELECT definition_id FROM queued WHERE job_limit > 0 OR key_limit > 0)
		GROUP BY 1, 2
	),
	job_slots AS (SELECT definition_id, sum(active) AS active FROM key_slots GROUP BY 1)
	INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation,
	                        priority, run_created_at, queue_name, payload, environment_id)
	SELECT q.id, q.project_id, q.definition_id, q.concurrency_key, q.ready_generation,
	       q.priority, q.created_at, $4, q.payload, q.environment_id
	FROM queued q
	LEFT JOIN job_slots js ON js.definition_id = q.definition_id
	LEFT JOIN key_slots ks ON ks.definition_id = q.definition_id AND ks.concurrency_key = q.concurrency_key
	WHERE q.stopped
	   OR (q.job_limit > 0 AND COALESCE(js.active, 0) >= q.job_limit)
	   OR (q.key_limit > 0 AND q.concurrency_key <> '' AND COALESCE(ks.active, 0) >= q.key_limit)
	ORDER BY q.id
	ON CONFLICT (run_id) DO UPDATE SET
		ready_generation = EXCLUDED.ready_generation, priority = EXCLUDED.priority,
		queue_name = EXCLUDED.queue_name, payload = EXCLUDED.payload,
		gate = NULL, attempt = NULL, parked_at = now(), released_at = NULL`

// pgQueStillQueuedSQL reads which runs of a claim are still queued and may be parked. A run it leaves out
// counts as won by another claim and its event is done with, so a workflow run, which has no job row, is
// read too, and never parks.
//
// run-kinds: job, workflow. runDefinition reads the definition of a run of either kind; any other has none.
var pgQueStillQueuedSQL = `
	SELECT r.id, r.ready_generation, r.project_id::text,
	       COALESCE(NOT j.enabled OR j.paused
	       OR COALESCE(j.max_concurrency, 0) > 0 OR COALESCE(j.max_concurrency_per_key, 0) > 0, false)
	FROM runs r
	LEFT JOIN ` + runDefinition + ` ON true
	WHERE r.id = ANY($1::uuid[]) AND (r.state = 'queued') IS TRUE
	  AND NOT EXISTS (
	      SELECT 1 FROM run_parked p
	      WHERE p.run_id = r.id AND p.ready_generation = r.ready_generation AND p.released_at IS NULL
	  )
	  AND j.id IS NOT NULL`

// claimBatch claims up to limit of the runs the candidates name, and parks those
// whose job has no room, in one round trip. queueName is the PgQue queue the
// candidates were read from.
func (q *PgQueQueue) claimBatch(
	ctx context.Context,
	queueName string,
	candidates []pgQueCandidate,
	limit int,
	filter pgQueClaimFilter,
) (pgQueClaimResult, error) {
	if len(candidates) == 0 || limit <= 0 {
		return pgQueClaimResult{Waiting: candidates}, nil
	}
	sender, ok := q.db.(batchSender)
	if !ok {
		return pgQueClaimResult{}, errors.New("pgque claim runs: db does not support batches")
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
	// The claim commits when the batch closes. A close error the server sent means it rolled back. One of
	// the connection leaves the claim unknown: it may have committed. It is reported as failed all the
	// same, because the caller must not run what it cannot be sure to hold, and a run that was claimed is
	// recovered when its lease ends. The events go back to the batch, where the compare-and-set drops those
	// of a run that is running.
	if closeErr := results.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("commit: %w", closeErr)
	}
	if err != nil {
		return pgQueClaimResult{}, fmt.Errorf("pgque claim runs: %w", err)
	}

	result := pgQueClaimResult{Claimed: claimed, Waiting: waitingCandidates(candidates, claimed, queued)}
	result.Lost = len(candidates) - len(result.Claimed) - len(result.Waiting)
	return q.parkLeftovers(ctx, sender, queueName, queued, result), nil
}

// parkLeftovers parks what a committed claim left blocked and drops those runs
// from Waiting. It cannot fail the claim: a park error is reported in ParkErr.
func (q *PgQueQueue) parkLeftovers(
	ctx context.Context,
	sender batchSender,
	queueName string,
	queued map[string]queuedRun,
	result pgQueClaimResult,
) pgQueClaimResult {
	blockable := lo.Filter(result.Waiting, func(candidate pgQueCandidate, _ int) bool {
		return queued[candidate.Event.RunID].CanBlock
	})
	if len(blockable) == 0 {
		return result
	}
	parked, stillQueued, err := q.parkBlocked(ctx, sender, queueName, blockable)
	if err != nil {
		result.ParkErr = err
		return result
	}
	result.Parked = parked
	result.Waiting = lo.Filter(result.Waiting, func(candidate pgQueCandidate, _ int) bool {
		if !queued[candidate.Event.RunID].CanBlock {
			return true
		}
		_, ok := stillQueued[candidate.Event.RunID]
		return ok
	})
	return result
}

// parkBlocked parks the runs their job cannot take and reports how many, with
// the runs that are still queued and not parked. It is its own transaction so a
// claim that leaves nothing blocked pays nothing for parking. It takes the same
// job locks as a claim, then the park lock, and counts the slots again.
func (q *PgQueQueue) parkBlocked(
	ctx context.Context,
	sender batchSender,
	queueName string,
	candidates []pgQueCandidate,
) (parked int64, stillQueued map[string]queuedRun, err error) {
	runIDs := make([]string, len(candidates))
	generations := make([]int64, len(candidates))
	payloads := make([]string, len(candidates))
	for i, candidate := range candidates {
		runIDs[i] = candidate.Event.RunID
		generations[i] = candidate.Event.Generation
		payloads[i] = candidate.Message.Payload
	}

	var batch pgx.Batch
	batch.Queue(pgQueLockLimitedJobsSQL, runIDs)
	batch.Queue(pgQueLockParkingJobsSQL, runIDs)
	batch.Queue(pgQueParkSQL, runIDs, generations, payloads, queueName)
	batch.Queue(pgQueStillQueuedSQL, runIDs)

	results := sender.SendBatch(ctx, &batch)
	parked, stillQueued, err = readParkResults(results)
	if closeErr := results.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("commit: %w", closeErr)
	}
	if err != nil {
		return 0, nil, fmt.Errorf("pgque park runs: %w", err)
	}
	return parked, stillQueued, nil
}

func readClaimResults(results pgx.BatchResults, limit int) ([]domain.JobRun, map[string]queuedRun, error) {
	if _, err := results.Exec(); err != nil {
		return nil, nil, fmt.Errorf("lock limited jobs: %w", err)
	}

	claimed, err := readClaimedRuns(results, limit)
	if err != nil {
		return nil, nil, err
	}

	queued, err := readQueuedRuns(results)
	if err != nil {
		return nil, nil, err
	}
	return claimed, queued, nil
}

func readParkResults(results pgx.BatchResults) (parked int64, queued map[string]queuedRun, err error) {
	if _, err := results.Exec(); err != nil {
		return 0, nil, fmt.Errorf("lock limited jobs: %w", err)
	}
	if _, err := results.Exec(); err != nil {
		return 0, nil, fmt.Errorf("lock parking jobs: %w", err)
	}
	tag, err := results.Exec()
	if err != nil {
		return 0, nil, fmt.Errorf("park: %w", err)
	}

	queued, err = readQueuedRuns(results)
	if err != nil {
		return 0, nil, err
	}
	return tag.RowsAffected(), queued, nil
}

func readClaimedRuns(results pgx.BatchResults, limit int) ([]domain.JobRun, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	defer rows.Close()
	claimed := make([]domain.JobRun, 0, limit)
	for rows.Next() {
		run, err := dbscan.ScanQueueClaimedRun(rows)
		if err != nil {
			return nil, fmt.Errorf("claim scan: %w", err)
		}
		claimed = append(claimed, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim rows: %w", err)
	}
	return claimed, nil
}

func readQueuedRuns(results pgx.BatchResults) (map[string]queuedRun, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, fmt.Errorf("queued runs: %w", err)
	}
	defer rows.Close()
	queued := map[string]queuedRun{}
	for rows.Next() {
		var runID string
		var run queuedRun
		if err := rows.Scan(&runID, &run.Generation, &run.ProjectID, &run.CanBlock); err != nil {
			return nil, fmt.Errorf("queued runs scan: %w", err)
		}
		queued[runID] = run
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("queued runs rows: %w", err)
	}
	return queued, nil
}

// waitingCandidates keeps the events of runs that are still queued at the
// generation the event names, one per run.
func waitingCandidates(candidates []pgQueCandidate, claimed []domain.JobRun, queued map[string]queuedRun) []pgQueCandidate {
	taken := make(map[string]struct{}, len(claimed))
	for i := range claimed {
		taken[claimed[i].ID] = struct{}{}
	}
	var waiting []pgQueCandidate
	for _, candidate := range candidates {
		runID := candidate.Event.RunID
		if _, ok := taken[runID]; ok {
			continue
		}
		run, ok := queued[runID]
		if !ok || run.Generation != candidate.Event.Generation {
			continue
		}
		taken[runID] = struct{}{}
		candidate.projectID = run.ProjectID
		waiting = append(waiting, candidate)
	}
	return waiting
}
