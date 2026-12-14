package queue

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/store"
)

func (q *PgQueQueue) nextWorkerRouteStart(routeCount int) int {
	if routeCount <= 1 {
		return 0
	}
	return int((q.workerRouteCursor.Add(1) - 1) % uint64(routeCount)) //nolint:gosec // both conversions are bounded by routeCount, an int
}

func (q *PgQueQueue) ForceTick(ctx context.Context, routeKey string) error {
	queueName := q.routeState(routeKey).queueName
	return q.forceTickQueue(ctx, queueName)
}

func (q *PgQueQueue) forceTickQueue(ctx context.Context, queueName string) error {
	return q.pgque(q.db).forceTick(ctx, queueName)
}

func (q *PgQueQueue) routeState(routeKey string) *pgQueRouteState {
	q.routeMu.Lock()
	defer q.routeMu.Unlock()
	state := q.routeStates[routeKey]
	if state == nil {
		state = newPgQueRouteState(pgQueQueueName(routeKey))
		state.manyProjects = routeKey == pgQueHTTPRouteKey
		q.routeStates[routeKey] = state
	}
	return state
}

func (q *PgQueQueue) routeConfigured(routeKey string) bool {
	state := q.routeState(routeKey)
	return state.configured.Load()
}

func (q *PgQueQueue) ensureRunRouteCached(ctx context.Context, run *domain.JobRun) error {
	routeKey, err := q.routeKeyForRun(ctx, q.db, run)
	if err != nil {
		return err
	}
	state := q.routeState(routeKey)
	return q.ensureRouteCached(ctx, state, routeKey, state.queueName)
}

// PrepareRouteForJob sets up the route the runs of job are sent on. It reads
// nothing: the job names its route, and a caller may hold a transaction.
func (q *PgQueQueue) PrepareRouteForJob(ctx context.Context, job *domain.Job) error {
	if job == nil {
		return nil
	}
	routeKey := pgQueHTTPRouteKey
	if job.ExecutionMode == domain.ExecutionModeWorker {
		routeKey = pgQueWorkerRouteKey(job.ProjectID, runQueueName(job.Queue), job.EnvironmentID)
	}
	state := q.routeState(routeKey)
	return q.ensureRouteCached(ctx, state, routeKey, state.queueName)
}

func (q *PgQueQueue) ensureRunRoutesCached(ctx context.Context, runs []*domain.JobRun) error {
	routeSet := pgQueRouteEnsureSet{}

	var workerRuns []*domain.JobRun
	var workerJobIDs []string
	var seenWorkerJobs map[string]struct{}
	for _, run := range runs {
		if run == nil || run.Status != domain.RunStateQueued {
			continue
		}
		if run.ExecutionMode != domain.ExecutionModeWorker {
			if err := q.ensureCachedRouteKeyOnce(ctx, &routeSet, pgQueHTTPRouteKey); err != nil {
				return err
			}
			continue
		}
		if run.JobID == "" {
			return fmt.Errorf("pgque worker route lookup: missing job id for run %s", run.ID)
		}
		if workerRuns == nil {
			workerRuns = make([]*domain.JobRun, 0, len(runs))
		}
		workerRuns = append(workerRuns, run)
		workerJobIDs, seenWorkerJobs = appendUniqueReadyWorkerJobID(workerJobIDs, seenWorkerJobs, run.JobID)
	}
	if len(workerRuns) == 0 {
		return nil
	}
	return q.ensureWorkerRoutesCached(ctx, &routeSet, workerRuns, workerJobIDs)
}

func (q *PgQueQueue) ensureWorkerRoutesCached(
	ctx context.Context, routeSet *pgQueRouteEnsureSet, runs []*domain.JobRun, jobIDs []string,
) error {
	workerRoutes, err := q.workerJobRoutes(ctx, q.db, jobIDs)
	if err != nil {
		return err
	}
	for _, run := range runs {
		route, ok := workerRoutes[run.JobID]
		if !ok {
			return fmt.Errorf("pgque worker route lookup: missing job %s", run.JobID)
		}
		routeKey := pgQueWorkerRouteKey(run.ProjectID, route.queueNameFor(run), route.environmentID)
		if err := q.ensureCachedRouteKeyOnce(ctx, routeSet, routeKey); err != nil {
			return err
		}
	}
	return nil
}

type pgQueRouteEnsureSet struct {
	smallRoutes [pgQueSmallRouteSetLimit]string
	routeCount  int
	seen        map[string]struct{}
}

func (q *PgQueQueue) ensureCachedRouteKeyOnce(
	ctx context.Context,
	routeSet *pgQueRouteEnsureSet,
	routeKey string,
) error {
	switch {
	case routeSet.seen != nil:
		if _, ok := routeSet.seen[routeKey]; ok {
			return nil
		}
		routeSet.seen[routeKey] = struct{}{}
	case containsRoute(routeSet.smallRoutes[:routeSet.routeCount], routeKey):
		return nil
	case routeSet.routeCount < len(routeSet.smallRoutes):
		routeSet.smallRoutes[routeSet.routeCount] = routeKey
		routeSet.routeCount++
	default:
		routeSet.seen = make(map[string]struct{}, routeSet.routeCount+1)
		for _, existing := range routeSet.smallRoutes {
			routeSet.seen[existing] = struct{}{}
		}
		routeSet.seen[routeKey] = struct{}{}
	}
	state := q.routeState(routeKey)
	if err := q.ensureRouteCached(ctx, state, routeKey, state.queueName); err != nil {
		return err
	}
	return nil
}

// ensureRoute creates what a route needs. Several processes run it for the same route at once,
// so every step must succeed when another one got there first (specs/queueroute).
func (q *PgQueQueue) ensureRoute(ctx context.Context, db store.DBTX, routeKey, queueName string) error {
	// No conflict target: the queue name is unique too and follows from the key, and a
	// concurrent insert of the same row can be caught by either index.
	//nolint:nilaway // callers use db itself when AcquireConn reports no pool
	if _, err := db.Exec(ctx, `
		INSERT INTO strait_pgque_routes (route_key, queue_name)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING`, routeKey, queueName); err != nil {
		return fmt.Errorf("pgque route upsert: %w", err)
	}
	q.invalidateWorkerRouteCache(routeKey)
	if q.cfg.OnNewRoute != nil {
		q.cfg.OnNewRoute(routeKey)
	}
	client := q.pgque(db)
	if err := client.createQueue(ctx, queueName); err != nil {
		return err
	}
	if err := client.setQueueConfig(ctx, queueName, "ticker_max_count", strconv.Itoa(q.cfg.ReceiveWindow)); err != nil {
		return err
	}
	rotationPeriod := pgQueIntervalSetting(q.cfg.RotationPeriod)
	if err := client.setQueueConfig(ctx, queueName, "rotation_period", rotationPeriod); err != nil {
		return err
	}
	return client.registerConsumer(ctx, queueName)
}

// waitForcedTickGap waits out what is left of ForcedTickGap since the last tick that claims forced
// on a route, so a claim that comes sooner than the gap still finds the events it was woken for
// visible, instead of skipping the tick: the wake that started it is spent, and a claim that found
// nothing would leave the event to the next poll. It reports false when ctx ended first. The
// caller holds state.receiving and not state.mu: claims of an active batch go on meanwhile.
func (q *PgQueQueue) waitForcedTickGap(ctx context.Context, state *pgQueRouteState) bool {
	if state.lastForceTick.IsZero() {
		return true
	}
	wait := q.cfg.ForcedTickGap - time.Since(state.lastForceTick)
	if wait <= 0 {
		return true
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// maybeForceTick makes the events committed so far visible to receive, at most once per
// ForcedTickGap for a route. The caller holds state.receiving.
func (q *PgQueQueue) maybeForceTick(ctx context.Context, state *pgQueRouteState, queueName string) {
	if !q.waitForcedTickGap(ctx, state) {
		return
	}
	began := time.Now()
	if err := q.forceTickQueue(ctx, queueName); err == nil {
		state.tickBegan, state.lastForceTick = began, time.Now()
	}
}

// RunTicker is the background of the ready-event log: it runs the ticker, redelivers returned
// events and maintains the tables until ctx ends.
//
// The ticker only makes a tick when a batch is full or the oldest event is older than the
// queue's lag limit; the ticks that make events visible to a claim are the ones the claim
// forces. So a call that makes no tick is the common one, and when the log is idle it is a
// transaction that does nothing. A call that made nothing doubles the wait before the next,
// up to TickIdleInterval, and a call that made a tick starts again from TickInterval.
func (q *PgQueQueue) RunTicker(ctx context.Context) {
	tickGap := q.cfg.TickInterval
	tick := time.NewTimer(tickGap)
	defer tick.Stop()
	maintenance := time.NewTicker(q.cfg.MaintenanceInterval)
	defer maintenance.Stop()
	redelivery := time.NewTicker(q.cfg.NackDelay)
	defer redelivery.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-redelivery.C:
			if err := q.redeliverDelayedEvents(ctx); err != nil {
				q.logBackgroundError(ctx, "maintenance", "pgque redelivery failed", err)
			}
		case <-tick.C:
			ticked, err := q.pgque(q.db).tickerAll(ctx)
			switch {
			case err != nil:
				q.logBackgroundError(ctx, "ticker", "pgque ticker failed", err)
			case ticked > 0:
				tickGap = q.cfg.TickInterval
			default:
				tickGap = min(tickGap*2, q.cfg.TickIdleInterval)
			}
			tick.Reset(tickGap)
		case <-maintenance.C:
			if err := q.Maintain(ctx); err != nil {
				q.logBackgroundError(ctx, "maintenance", "pgque maintenance failed", err)
			}
		}
	}
}

// pgQueMaxRedeliveryPasses bounds one redelivery tick; PgQue moves ten events a
// pass.
const pgQueMaxRedeliveryPasses = 100

// redeliverDelayedEvents returns nacked events to their queues. Without it a
// nacked event stays in the retry queue and only the ready-run reconciler would
// send the run again.
func (q *PgQueQueue) redeliverDelayedEvents(ctx context.Context) error {
	client := q.pgque(q.db)
	for range pgQueMaxRedeliveryPasses {
		moved, err := client.redeliverRetries(ctx)
		if err != nil || moved == 0 {
			return err
		}
	}
	return nil
}

func (q *PgQueQueue) logBackgroundError(ctx context.Context, operation, message string, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	if qm, metricErr := Metrics(); metricErr == nil && qm != nil {
		attrs := metric.WithAttributes(
			attribute.String("operation", pgQueBackgroundOperationLabel(operation)),
		)
		qm.PgQueBackgroundErrors.Add(ctx, 1, attrs)
	}
	logger := q.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn(message, "error", err)
}

func recordPgQueConsumerLag(ctx context.Context, lag int64) {
	if ctx.Err() != nil {
		return
	}
	if qm, metricErr := Metrics(); metricErr == nil && qm != nil {
		qm.PgQueConsumerLag.Record(ctx, lag)
	}
}

func pgQueBackgroundOperationLabel(operation string) string {
	switch operation {
	case "ticker", "maintenance", "nack", "park":
		return operation
	default:
		return "other"
	}
}

func (q *PgQueQueue) Maintain(ctx context.Context) error {
	rotationQueues, err := q.rotationQueuesDueForMaintenance(ctx)
	if err != nil {
		return err
	}
	client := q.pgque(q.db)
	for _, queueName := range rotationQueues {
		if err := client.rotateTablesStep1(ctx, queueName); err != nil {
			return err
		}
	}
	return client.rotateTablesStep2(ctx)
}

func (q *PgQueQueue) rotationQueuesDueForMaintenance(ctx context.Context) ([]string, error) {
	rows, err := q.db.Query(ctx, `
		SELECT func_arg
		FROM pgque.maint_operations()
		WHERE func_name = 'pgque.maint_rotate_tables_step1'
		  AND func_arg IS NOT NULL
		ORDER BY func_arg`)
	if err != nil {
		return nil, fmt.Errorf("pgque maintain operations: %w", err)
	}
	defer rows.Close()

	queueNames := []string{}
	for rows.Next() {
		var queueName string
		if err := rows.Scan(&queueName); err != nil {
			return nil, fmt.Errorf("pgque maintain operation scan: %w", err)
		}
		queueNames = append(queueNames, queueName)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgque maintain operations rows: %w", err)
	}
	return queueNames, nil
}

func pgQueIntervalSetting(d time.Duration) string {
	if d <= 0 {
		d = pgQueDefaultRotationPeriod
	}
	return strconv.FormatInt(d.Microseconds(), 10) + " microseconds"
}
