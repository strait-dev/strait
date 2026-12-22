package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

const pgQueSmallReadyWorkerJobSetLimit = 8

// pgQueInitialReadyGeneration is the generation a new run is created with.
const pgQueInitialReadyGeneration int64 = 1

func (q *PgQueQueue) sendReadyEvent(ctx context.Context, db store.DBTX, run *domain.JobRun) error {
	routeKey, err := q.routeKeyForRun(ctx, db, run)
	if err != nil {
		return err
	}
	state := q.routeState(routeKey)
	if err := q.ensureRouteForSend(ctx, db, state, routeKey); err != nil {
		return err
	}
	generation, err := q.readyGeneration(ctx, db, run.ID)
	if err != nil {
		return err
	}
	payload := marshalPgQueReadyEventText(pgQueReadyEvent{
		RunID:      run.ID,
		RouteKey:   routeKey,
		Generation: generation,
		Priority:   run.Priority,
	})
	if err := q.pgque(db).sendText(ctx, state.queueName, pgQueReadyEventType, payload); err != nil {
		return fmt.Errorf("pgque send ready event: %w", err)
	}
	if err := q.recordReadyEmitBatch(ctx, db, []string{run.ID}, []int64{generation}); err != nil {
		return err
	}
	return nil
}

func (q *PgQueQueue) sendFreshReadyEvent(ctx context.Context, db store.DBTX, run *domain.JobRun) error {
	routeKey, err := q.routeKeyForRun(ctx, db, run)
	if err != nil {
		return err
	}
	state := q.routeState(routeKey)
	if err := q.ensureRouteForSend(ctx, db, state, routeKey); err != nil {
		return err
	}
	payload := marshalPgQueReadyEventText(pgQueReadyEvent{
		RunID:      run.ID,
		RouteKey:   routeKey,
		Generation: pgQueInitialReadyGeneration,
		Priority:   run.Priority,
	})
	if err := q.pgque(db).sendText(ctx, state.queueName, pgQueReadyEventType, payload); err != nil {
		return fmt.Errorf("pgque send ready event: %w", err)
	}
	if err := q.recordReadyEmitBatch(ctx, db, []string{run.ID}, []int64{pgQueInitialReadyGeneration}); err != nil {
		return err
	}
	return nil
}

// readyEventWrite sends the ready event of a run in the statement that creates it, and marks
// it sent. It is made only for a run created queued on the route the write was made for: the
// insert decides the mode, the queue and the environment of the run, and a run that goes to another
// route keeps no event until one is sent to it.
type readyEventWrite struct {
	queueName string
	payload   string
	// worker is where the runs of the route go, or nil for the route of HTTP runs.
	worker *domain.WorkerQueueRef
	sent   bool
}

var _ store.RunWrite = (*readyEventWrite)(nil)

// newReadyEventWrite needs the run's id, which preparing its insert sets.
func (q *PgQueQueue) newReadyEventWrite(run *domain.JobRun) *readyEventWrite {
	routeKey := expectedRouteKey(run)
	write := &readyEventWrite{
		queueName: q.routeState(routeKey).queueName,
		payload: marshalPgQueReadyEventText(pgQueReadyEvent{
			RunID:      run.ID,
			RouteKey:   routeKey,
			Generation: pgQueInitialReadyGeneration,
			Priority:   run.Priority,
		}),
	}
	if run.ExecutionMode == domain.ExecutionModeWorker {
		write.worker = &domain.WorkerQueueRef{
			ProjectID: run.ProjectID, QueueName: runQueueName(run.QueueName), EnvironmentID: run.JobEnvironmentID,
		}
	}
	return write
}

// RunWrite implements store.RunWrite. The marker reads from the send, so the send runs.
func (w *readyEventWrite) RunWrite(bind func(any) string) (expressions, written string) {
	onRoute := "m.dispatch_mode = 'http'"
	if w.worker != nil {
		// The insert creates no run in another project than the one it names.
		onRoute = `m.dispatch_mode = 'worker'
		AND COALESCE(NULLIF(m.queue_name, ''), 'default') = ` + bind(w.worker.QueueName) + `::text
		AND COALESCE(m.environment_id::text, '') = ` + bind(w.worker.EnvironmentID) + `::text`
	}
	return `ready_sent AS (
	SELECT m.id, pgque.send(` + bind(w.queueName) + `::text, ` + bind(pgQueReadyEventType) + `::text, ` + bind(w.payload) + `::text)
	FROM moved m WHERE m.state = 'queued' AND ` + onRoute + `
),
ready_marked AS (
	INSERT INTO strait_pgque_ready_events (run_id, ready_generation)
	SELECT s.id, ` + bind(pgQueInitialReadyGeneration) + `::bigint FROM ready_sent s
	RETURNING 1
)`, "ready_marked"
}

// Written implements store.RunWrite.
func (w *readyEventWrite) Written(rows int64) { w.sent = rows > 0 }

func (q *PgQueQueue) sendReadyEvents(ctx context.Context, db store.DBTX, runs []*domain.JobRun) error {
	readyRuns, runIDs, err := q.readyRunsForEvents(ctx, db, runs)
	if err != nil {
		return err
	}
	if len(readyRuns) == 0 {
		return nil
	}
	generations, err := q.readyGenerations(ctx, db, runIDs)
	if err != nil {
		return err
	}
	ordered := make([]int64, 0, len(readyRuns))
	for _, readyRun := range readyRuns {
		generation, ok := generations[readyRun.run.ID]
		if !ok {
			return fmt.Errorf("pgque ready generation: missing run %s", readyRun.run.ID)
		}
		ordered = append(ordered, generation)
	}
	return q.emitReadyEvents(ctx, db, readyRuns, runIDs, ordered)
}

func (q *PgQueQueue) sendFreshReadyEvents(ctx context.Context, db store.DBTX, runs []*domain.JobRun) error {
	readyRuns, runIDs, err := q.readyRunsForEvents(ctx, db, runs)
	if err != nil {
		return err
	}
	if len(readyRuns) == 0 {
		return nil
	}
	generations := make([]int64, len(readyRuns))
	for i := range generations {
		generations[i] = pgQueInitialReadyGeneration
	}
	return q.emitReadyEvents(ctx, db, readyRuns, runIDs, generations)
}

// emitReadyEvents sends one event per run, in one batch per route, and records what was
// sent. generations and runIDs are in the order of readyRuns, which is not empty.
func (q *PgQueQueue) emitReadyEvents(
	ctx context.Context, db store.DBTX, readyRuns []pgQueReadyRun, runIDs []string, generations []int64,
) error {
	routeKey := readyRuns[0].routeKey
	payloads := make([]string, 0, len(readyRuns))
	var byRoute map[string][]string
	for i, readyRun := range readyRuns {
		payloadText := marshalPgQueReadyEventText(pgQueReadyEvent{
			RunID:      readyRun.run.ID,
			RouteKey:   readyRun.routeKey,
			Generation: generations[i],
			Priority:   readyRun.run.Priority,
		})
		switch {
		case byRoute != nil:
			byRoute[readyRun.routeKey] = append(byRoute[readyRun.routeKey], payloadText)
		case readyRun.routeKey == routeKey:
			payloads = append(payloads, payloadText)
		default:
			byRoute = make(map[string][]string, len(readyRuns))
			byRoute[routeKey] = payloads
			byRoute[readyRun.routeKey] = append(byRoute[readyRun.routeKey], payloadText)
		}
	}
	if byRoute == nil {
		if err := q.sendReadyPayloadBatch(ctx, db, routeKey, payloads); err != nil {
			return err
		}
	} else {
		for routeKey, payloads := range byRoute {
			if err := q.sendReadyPayloadBatch(ctx, db, routeKey, payloads); err != nil {
				return err
			}
		}
	}
	return q.recordReadyEmitBatch(ctx, db, runIDs, generations)
}

func marshalPgQueReadyEvent(event pgQueReadyEvent) []byte {
	return []byte(marshalPgQueReadyEventText(event))
}

func marshalPgQueReadyEventText(event pgQueReadyEvent) string {
	var out strings.Builder
	// The member names, quotes and two numbers around the two strings.
	const envelopeLen = 72
	out.Grow(len(event.RunID) + len(event.RouteKey) + envelopeLen)
	out.WriteString(`{"run_id":`)
	writePgQueJSONString(&out, event.RunID)
	out.WriteString(`,"route_key":`)
	writePgQueJSONString(&out, event.RouteKey)
	out.WriteString(`,"generation":`)
	writePgQueInt64(&out, event.Generation)
	out.WriteString(`,"priority":`)
	writePgQueInt64(&out, int64(event.Priority))
	out.WriteByte('}')
	return out.String()
}

func writePgQueInt64(out *strings.Builder, value int64) {
	var buffer [20]byte
	out.Write(strconv.AppendInt(buffer[:0], value, 10))
}

func writePgQueJSONString(out *strings.Builder, value string) {
	const hex = "0123456789abcdef"

	out.WriteByte('"')
	start := 0
	for i := range len(value) {
		c := value[i]
		switch c {
		case '\\', '"':
			out.WriteString(value[start:i])
			out.WriteByte('\\')
			out.WriteByte(c)
			start = i + 1
		case '\b':
			out.WriteString(value[start:i])
			out.WriteString(`\b`)
			start = i + 1
		case '\f':
			out.WriteString(value[start:i])
			out.WriteString(`\f`)
			start = i + 1
		case '\n':
			out.WriteString(value[start:i])
			out.WriteString(`\n`)
			start = i + 1
		case '\r':
			out.WriteString(value[start:i])
			out.WriteString(`\r`)
			start = i + 1
		case '\t':
			out.WriteString(value[start:i])
			out.WriteString(`\t`)
			start = i + 1
		default:
			if c < firstPrintableByte {
				out.WriteString(value[start:i])
				out.WriteString(`\u00`)
				out.WriteByte(hex[c>>4])
				out.WriteByte(hex[c&0xf])
				start = i + 1
			}
		}
	}
	out.WriteString(value[start:])
	out.WriteByte('"')
}

func (q *PgQueQueue) sendReadyPayloadBatch(ctx context.Context, db store.DBTX, routeKey string, payloads []string) error {
	state := q.routeState(routeKey)
	if err := q.ensureRouteForSend(ctx, db, state, routeKey); err != nil {
		return err
	}
	if err := q.pgque(db).sendTextBatch(ctx, state.queueName, pgQueReadyEventType, payloads); err != nil {
		return fmt.Errorf("pgque send ready event batch: %w", err)
	}
	return nil
}

func (q *PgQueQueue) readyRunsForEvents(ctx context.Context, db store.DBTX, runs []*domain.JobRun) ([]pgQueReadyRun, []string, error) {
	var readyRuns []pgQueReadyRun
	var runIDs []string
	var workerJobIDs []string
	var seenWorkerJobs map[string]struct{}
	for _, run := range runs {
		if run == nil || run.Status != domain.RunStateQueued {
			continue
		}
		if readyRuns == nil {
			readyRuns = make([]pgQueReadyRun, 0, len(runs))
			runIDs = make([]string, 0, len(runs))
		}
		readyRuns = append(readyRuns, pgQueReadyRun{run: run})
		runIDs = append(runIDs, run.ID)
		if run.ExecutionMode != domain.ExecutionModeWorker {
			continue
		}
		if run.JobID == "" {
			return nil, nil, fmt.Errorf("pgque worker route lookup: missing job id for run %s", run.ID)
		}
		workerJobIDs, seenWorkerJobs = appendUniqueReadyWorkerJobID(workerJobIDs, seenWorkerJobs, run.JobID)
	}
	lookup, err := q.workerRouteLookup(ctx, db, workerJobIDs)
	if err != nil {
		return nil, nil, err
	}
	if err := setReadyRouteKeys(readyRuns, lookup); err != nil {
		return nil, nil, err
	}
	return readyRuns, runIDs, nil
}

// workerRouteLookup reads the routes of the jobs at once and returns how to look one up.
// It reads nothing for no job.
func (q *PgQueQueue) workerRouteLookup(
	ctx context.Context, db store.DBTX, jobIDs []string,
) (func(jobID string) (pgQueWorkerJobRoute, bool), error) {
	if len(jobIDs) == 1 {
		route, ok, err := q.workerJobRoute(ctx, db, jobIDs[0])
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("pgque worker route lookup: missing job %s", jobIDs[0])
		}
		return func(string) (pgQueWorkerJobRoute, bool) { return route, true }, nil
	}
	var routes map[string]pgQueWorkerJobRoute
	if len(jobIDs) > 0 {
		var err error
		if routes, err = q.workerJobRoutes(ctx, db, jobIDs); err != nil {
			return nil, err
		}
	}
	return func(jobID string) (pgQueWorkerJobRoute, bool) {
		route, ok := routes[jobID]
		return route, ok
	}, nil
}

// setReadyRouteKeys gives each run the route its event goes to. Consecutive runs of one
// job, project and queue share the key built for the first.
func setReadyRouteKeys(readyRuns []pgQueReadyRun, lookup func(jobID string) (pgQueWorkerJobRoute, bool)) error {
	var lastJobID, lastProjectID, lastQueueName, lastRouteKey string
	for i := range readyRuns {
		run := readyRuns[i].run
		if run.ExecutionMode != domain.ExecutionModeWorker {
			readyRuns[i].routeKey = pgQueHTTPRouteKey
			continue
		}
		route, ok := lookup(run.JobID)
		if !ok {
			return fmt.Errorf("pgque worker route lookup: missing job %s", run.JobID)
		}
		queueName := route.queueNameFor(run)
		if run.JobID == lastJobID && run.ProjectID == lastProjectID && queueName == lastQueueName {
			readyRuns[i].routeKey = lastRouteKey
			continue
		}
		routeKey := pgQueWorkerRouteKey(run.ProjectID, queueName, route.environmentID)
		readyRuns[i].routeKey = routeKey
		lastJobID = run.JobID
		lastProjectID = run.ProjectID
		lastQueueName = queueName
		lastRouteKey = routeKey
	}
	return nil
}

func appendUniqueReadyWorkerJobID(workerJobIDs []string, seen map[string]struct{}, jobID string) (ids []string, index map[string]struct{}) {
	if seen != nil {
		if _, ok := seen[jobID]; ok {
			return workerJobIDs, seen
		}
		seen[jobID] = struct{}{}
		return append(workerJobIDs, jobID), seen
	}

	if slices.Contains(workerJobIDs, jobID) {
		return workerJobIDs, nil
	}
	workerJobIDs = append(workerJobIDs, jobID)
	if len(workerJobIDs) > pgQueSmallReadyWorkerJobSetLimit {
		seen = make(map[string]struct{}, len(workerJobIDs))
		for _, workerJobID := range workerJobIDs {
			seen[workerJobID] = struct{}{}
		}
	}
	return workerJobIDs, seen
}

type pgQueReadyRun struct {
	run      *domain.JobRun
	routeKey string
}

// ReadyEmitStaleAfter is how long a ready marker is trusted. A consumer
// can finish a batch without claiming every event in it (a batch another
// process already finished, a nack that finds no batch), and the marker then
// outlives an event that no longer exists. A run still queued with no claim
// this long after its marker is treated as having lost its event. The value
// sits well inside the shortest default start deadline (the job timeout plus
// 60 seconds) so a lost event is repaired before the run expires.
const ReadyEmitStaleAfter = 20 * time.Second

// ReconcileReadyRuns re-emits PgQue ready events for currently claimable runs
// whose ready generation is missing a PgQue emit marker, or whose marker is
// older than ReadyEmitStaleAfter. A re-emit refreshes the marker, so a run
// that is only waiting its turn is re-sent at most once per stale period. A
// parked run has no event on purpose and is left alone. The claim is a
// compare-and-set, so a re-emitted event cannot run a run twice.
func (q *PgQueQueue) ReconcileReadyRuns(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	return q.releaseAsLeader(ctx, "strait:ready-run-reconciler", "reconcile ready runs", func(tx store.DBTX) (int, error) {
		runs, err := strandedReadyRuns(ctx, tx, limit)
		if err != nil || len(runs) == 0 {
			return 0, err
		}
		return len(runs), q.sendReadyEvents(ctx, tx, runs)
	})
}

func strandedReadyRuns(ctx context.Context, db store.DBTX, limit int) ([]*domain.JobRun, error) {
	// run-kinds: job, workflow. runDefinition reads the definition of a run of either kind; any other has none.
	rows, err := db.Query(ctx, `
		SELECT r.id, r.definition_id, r.project_id, r.state, r.attempt, r.priority,
		       r.dispatch_mode, r.queue_name
		FROM runs r
		LEFT JOIN `+runDefinition+` ON true
		LEFT JOIN strait_pgque_ready_events emit
		  ON emit.run_id = r.id AND emit.ready_generation = r.ready_generation
		WHERE r.state = 'queued' AND r.index_state = 'active'
		  AND (emit.run_id IS NULL OR emit.emitted_at < NOW() - make_interval(secs => $2::double precision))
		  AND (j.enabled AND NOT j.paused) IS TRUE
		  AND (r.next_retry_at IS NULL OR r.next_retry_at <= NOW())
		  AND NOT EXISTS (
		      SELECT 1 FROM run_parked p
		      WHERE p.run_id = r.id AND p.ready_generation = r.ready_generation AND p.released_at IS NULL
		  )
		ORDER BY r.priority DESC, r.queued_at, r.id
		LIMIT $1`, limit, ReadyEmitStaleAfter.Seconds())
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	runs := make([]*domain.JobRun, 0, limit)
	for rows.Next() {
		run := &domain.JobRun{}
		if err := rows.Scan(
			&run.ID,
			&run.JobID,
			&run.ProjectID,
			&run.Status,
			&run.Attempt,
			&run.Priority,
			&run.ExecutionMode,
			&run.QueueName,
		); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows: %w", err)
	}
	return runs, nil
}

// releaseParkedRunsSQL walks the jobs that have parked runs, one index probe
// each, and releases from those that may have room, in the job id order every
// other holder of park locks uses.
const releaseParkedRunsSQL = `
	WITH RECURSIVE waiting AS (
		(SELECT definition_id FROM run_parked WHERE released_at IS NULL AND gate IS NULL
		 ORDER BY definition_id LIMIT 1)
		UNION ALL
		SELECT (SELECT p.definition_id FROM run_parked p
		        WHERE p.released_at IS NULL AND p.gate IS NULL AND p.definition_id > w.definition_id
		        ORDER BY p.definition_id LIMIT 1)
		FROM waiting w
		WHERE w.definition_id IS NOT NULL
	)
	SELECT COALESCE(sum(queue_release_parked(open.id, '{}', $1)), 0)::int
	FROM (
		SELECT j.id
		FROM waiting w
		CROSS JOIN LATERAL (
			SELECT id, enabled, paused, max_concurrency FROM jobs WHERE id = w.definition_id
			UNION ALL
			SELECT id, true, false, max_concurrency FROM workflows WHERE id = w.definition_id
		) j
		WHERE j.enabled AND NOT j.paused
		  AND (COALESCE(j.max_concurrency, 0) = 0
		       OR j.max_concurrency > (SELECT count(*) FROM run_slots s WHERE s.definition_id = j.id))
		ORDER BY j.id
	) open`

// ReleaseParkedRuns releases parked runs that have room, at most perJob of one
// job. Whatever makes room releases them itself; this covers what that misses: a
// released run canceled before it was claimed, a release that was capped, a run
// parked as its job was being changed, and a release a transaction passed over
// rather than wait for a park lock out of job id order.
func (q *PgQueQueue) ReleaseParkedRuns(ctx context.Context, perJob int) (int64, error) {
	if perJob <= 0 {
		return 0, nil
	}
	released, err := q.releaseAsLeader(ctx, "strait:parked-run-release", "release parked runs", func(tx store.DBTX) (int, error) {
		var released int
		if err := tx.QueryRow(ctx, releaseParkedRunsSQL, perJob).Scan(&released); err != nil {
			return 0, fmt.Errorf("release: %w", err)
		}
		return released, nil
	})
	if err != nil {
		return 0, err
	}
	if released > 0 {
		if qm, err := Metrics(); err == nil {
			qm.ParkedRunsSweptTotal.Add(ctx, released)
		}
	}
	return released, nil
}

// ActivateDueRuns queues due delayed runs and releases due retries. The state
// change and the ready event share a transaction, so a crash cannot leave a
// released run without an event.
func (q *PgQueQueue) ActivateDueRuns(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	return q.releaseAsLeader(ctx, "strait:activate-due-runs", "activate due runs", func(tx store.DBTX) (int, error) {
		return q.releaseDueRuns(ctx, tx, limit)
	})
}

// releaseDueRuns releases one batch of ActivateDueRuns on its transaction.
func (q *PgQueQueue) releaseDueRuns(ctx context.Context, tx store.DBTX, limit int) (int, error) {
	// Half the room is for delayed runs and the rest for retries, so a
	// backlog of one cannot hold back the other.
	delayedLimit := limit
	if limit > 1 {
		delayedLimit = limit / 2
	}
	runs, err := store.ActivateScheduledRuns(ctx, tx, delayedLimit)
	if err != nil {
		return 0, err
	}
	if remaining := limit - len(runs); remaining > 0 {
		retries, err := store.ReleaseDueRetries(ctx, tx, remaining)
		if err != nil {
			return 0, err
		}
		recordRetryReleaseLag(ctx, retries)
		runs = append(runs, retries...)
	}
	if remaining := limit - len(runs); remaining > 0 && delayedLimit < limit {
		more, err := store.ActivateScheduledRuns(ctx, tx, remaining)
		if err != nil {
			return 0, err
		}
		runs = append(runs, more...)
	}
	// Snooze wakes have their own batch, so no backlog above holds them back.
	woken, err := store.WakeSnoozedRuns(ctx, tx, limit)
	if err != nil {
		return 0, err
	}
	runs = append(runs, woken...)
	if len(runs) == 0 {
		return 0, nil
	}
	if err := q.sendReadyEvents(ctx, tx, runs); err != nil {
		return 0, err
	}
	return len(runs), nil
}

// AnnounceQueuedInTx sends the ready events of runs that the caller's transaction moved back to
// queued, so that a resumed run cannot be left without one.
func (q *PgQueQueue) AnnounceQueuedInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if len(runs) == 0 {
		return nil
	}
	if err := q.ensureRunRoutesInTx(ctx, tx, runs); err != nil {
		return err
	}
	if err := q.sendReadyEvents(ctx, tx, runs); err != nil {
		return fmt.Errorf("pgque announce queued runs: %w", err)
	}
	return nil
}

// RequeuePausedJobRuns resumes paused pipeline-owned runs. The state change and
// the ready event share a transaction so resume cannot strand a queued run
// without a matching PgQue event.
func (q *PgQueQueue) RequeuePausedJobRuns(ctx context.Context, pipelineRunID string) (int64, error) {
	if pipelineRunID == "" {
		return 0, nil
	}
	return q.releaseInTx(ctx, "requeue paused job runs", func(tx store.DBTX) (int, error) {
		return q.requeuePausedRuns(ctx, tx, pipelineRunID)
	})
}

// RequeuePausedJobRunsInTx is RequeuePausedJobRuns on a transaction the caller holds.
func (q *PgQueQueue) RequeuePausedJobRunsInTx(ctx context.Context, tx store.DBTX, pipelineRunID string) (int64, error) {
	count, err := q.requeuePausedRuns(ctx, tx, pipelineRunID)
	if err != nil {
		return 0, fmt.Errorf("pgque requeue paused job runs: %w", err)
	}
	return int64(count), nil
}

func (q *PgQueQueue) requeuePausedRuns(ctx context.Context, tx store.DBTX, pipelineRunID string) (int, error) {
	runs, err := store.RequeuePausedRuns(ctx, tx, pipelineRunID)
	if err != nil || len(runs) == 0 {
		return 0, err
	}
	// A run that still waits for its retry gets its ready event when the retry is due.
	ready := lo.Filter(runs, func(run *domain.JobRun, _ int) bool { return run.NextRetryAt == nil })
	return len(runs), q.sendReadyEvents(ctx, tx, ready)
}

// releaseAsLeader is releaseInTx for a background loop: while another process
// holds the loop's advisory lock it releases nothing.
func (q *PgQueQueue) releaseAsLeader(ctx context.Context, lock, op string, release func(store.DBTX) (int, error)) (int64, error) {
	return q.releaseInTx(ctx, op, func(tx store.DBTX) (int, error) {
		var leader bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, lock).Scan(&leader); err != nil {
			return 0, fmt.Errorf("leader lock: %w", err)
		}
		if !leader {
			return 0, nil
		}
		return release(tx)
	})
}

// maxRoutesPerRelease bounds how many routes one release sets up. The next pass goes on with the rest.
const maxRoutesPerRelease = 32

// releaseInTx runs release in a transaction of its own and commits. release starts again after
// a rollback when it needs a route that is not set up: the pool may have no second connection
// for the setup while the transaction holds one.
func (q *PgQueQueue) releaseInTx(ctx context.Context, op string, release func(store.DBTX) (int, error)) (int64, error) {
	beginner, ok := q.db.(store.TxBeginner)
	if !ok {
		return 0, fmt.Errorf("pgque %s requires transaction support", op)
	}
	count, err := q.releaseOnce(ctx, beginner, op, release)
	// One pass names one route at a time, and each retry sets up another.
	for range maxRoutesPerRelease {
		var unprepared *UnpreparedRoutesError
		if !errors.As(err, &unprepared) {
			break
		}
		if err := q.PrepareRoutes(ctx, unprepared.RouteKeys); err != nil {
			return 0, fmt.Errorf("pgque %s: %w", op, err)
		}
		count, err = q.releaseOnce(ctx, beginner, op, release)
	}
	return count, err
}

func (*PgQueQueue) releaseOnce(ctx context.Context, beginner store.TxBeginner, op string, release func(store.DBTX) (int, error)) (int64, error) {
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("pgque %s: begin tx: %w", op, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	count, err := release(tx)
	if err != nil {
		return 0, fmt.Errorf("pgque %s: %w", op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("pgque %s: commit: %w", op, err)
	}
	return int64(count), nil
}

func recordRetryReleaseLag(ctx context.Context, runs []*domain.JobRun) {
	metrics, err := Metrics()
	if err != nil || metrics == nil {
		return
	}
	for _, run := range runs {
		if run.NextRetryAt == nil {
			continue
		}
		if lag := time.Since(*run.NextRetryAt).Seconds(); lag >= 0 {
			metrics.RetryScheduleLag.Record(ctx, lag)
		}
		run.NextRetryAt = nil
	}
}

func (q *PgQueQueue) recordReadyEmitBatch(ctx context.Context, db store.DBTX, runIDs []string, readyGenerations []int64) error {
	if len(runIDs) == 0 {
		return nil
	}
	if len(runIDs) != len(readyGenerations) {
		return errors.New("pgque record ready emits: mismatched id/generation counts")
	}
	if _, err := db.Exec(ctx, `
		INSERT INTO strait_pgque_ready_events (run_id, ready_generation)
		SELECT DISTINCT run_id, ready_generation
		FROM unnest($1::uuid[], $2::bigint[]) AS input(run_id, ready_generation)
		ON CONFLICT (run_id, ready_generation) DO UPDATE SET emitted_at = NOW()`, runIDs, readyGenerations); err != nil {
		return fmt.Errorf("pgque record ready emits: %w", err)
	}
	return nil
}

func (q *PgQueQueue) tickReadyRoute(ctx context.Context, run *domain.JobRun) error {
	routeKey, err := q.routeKeyForRun(ctx, q.db, run)
	if err != nil {
		return err
	}
	queueName := pgQueQueueName(routeKey)
	if err := q.pgque(q.db).ticker(ctx, queueName); err != nil {
		return fmt.Errorf("pgque tick ready route %s: %w", routeKey, err)
	}
	return nil
}
