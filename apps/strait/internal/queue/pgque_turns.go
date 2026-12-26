package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// The runs of every project's HTTP jobs share one route. Two things keep a project with a backlog
// from holding up the others (specs/projectturns):
//
//   - The projects of a batch take turns (takeTurns), so the backlog of one is one turn among many.
//   - PgQue gives the next batch only after this one is acked, so the event of a run that came
//     after the batch is out of reach while the batch lasts. A claim then looks ahead: it reads
//     queued runs of the projects the batch has nothing of from the runs, and they take their
//     turn at once. Their events stay in the log. When they are read, the claim finds the run
//     started, as it does for an event sent twice, so a process that dies holding what it looked
//     up loses nothing.

const (
	// pgQueLookGap is how long a batch is claimed from before the first look ahead, and the least
	// time between two.
	pgQueLookGap = 10 * time.Millisecond
	// pgQueLookIdleGap is the most time between two looks. A look that finds nothing doubles the
	// gap up to it, so a backlog with no other project beside it is claimed at full speed.
	pgQueLookIdleGap = 40 * time.Millisecond
	// pgQueLookRest is how many times the length of a look passes before the next one, so a look
	// that is slow, as with thousands of jobs that have runs, is made less often.
	pgQueLookRest = 10
	// pgQueLookRunsPerJob is the most runs one look takes of a job.
	pgQueLookRunsPerJob = 10
)

// pgQueLookIndexOnlySQL keeps the plan of pgQueLookSQL on the indexes whose order it asks for.
// Postgres keeps the plan of a prepared statement, and one made on a small table would otherwise
// scan all runs, or all runs of a project, for each job.
const pgQueLookIndexOnlySQL = `SELECT set_config('enable_seqscan', 'off', true), set_config('enable_sort', 'off', true)`

// pgQueLookSQL reads a few runs a claim could take of each HTTP job, outside the projects in $1.
// It steps through idx_runs_live from job to job, so it costs what the jobs with unfinished runs
// cost and not their backlogs. Each ORDER BY is the order of the one index to read, which the plan
// cannot get in another way, and each LIMIT 1 keeps a lookup by id from becoming a join with the
// whole table. A job with parked runs has no room for a new one, and its runs wait in state queued,
// so only those released to it are read. Runs with a next_retry_at get their ready event when it
// has passed.
//
// run-kinds: job, workflow, agent, external. It finds runs by index_state.
const pgQueLookSQL = `
WITH RECURSIVE live AS (
	(SELECT r.definition_id FROM runs r WHERE r.index_state = ANY('{active}'::text[])
	 ORDER BY r.index_state, r.definition_id LIMIT 1)
	UNION ALL
	SELECT (SELECT r.definition_id FROM runs r
	        WHERE r.index_state = ANY('{active}'::text[]) AND r.definition_id > l.definition_id
	        ORDER BY r.index_state, r.definition_id LIMIT 1)
	FROM live l WHERE l.definition_id IS NOT NULL
)
SELECT found.id, found.ready_generation, found.priority, found.created_at, found.project_id::text
FROM live l
CROSS JOIN LATERAL (
	SELECT j.id, EXISTS (SELECT 1 FROM run_parked p WHERE p.project_id = j.project_id AND p.definition_id = j.id) AS parks
	FROM jobs j
	WHERE j.id = l.definition_id AND j.enabled AND NOT j.paused AND j.dispatch_mode = 'http'
	  AND NOT (j.project_id = ANY($1::uuid[]))
	LIMIT 1
) job
CROSS JOIN LATERAL (
	(SELECT r.id, r.ready_generation, r.priority, r.created_at, r.project_id
	 FROM runs r
	 WHERE NOT job.parks AND r.index_state = ANY('{active}'::text[]) AND r.definition_id = job.id
	   AND r.state = 'queued' AND r.dispatch_mode = 'http' AND r.next_retry_at IS NULL
	   AND (r.deadline_at IS NULL OR r.deadline_at > now())
	   AND (r.expires_at IS NULL OR r.expires_at > now())
	 ORDER BY r.index_state, r.definition_id
	 LIMIT $2)
	UNION ALL
	(SELECT r.id, r.ready_generation, r.priority, r.created_at, r.project_id
	 FROM (SELECT p.run_id, p.ready_generation FROM run_parked p
	       WHERE job.parks AND p.definition_id = job.id AND p.released_at IS NOT NULL
	       ORDER BY p.definition_id, p.released_at LIMIT $2) p
	 CROSS JOIN LATERAL (
		SELECT * FROM runs r
		WHERE r.id = p.run_id AND r.ready_generation = p.ready_generation
		  AND r.state = 'queued' AND r.dispatch_mode = 'http' AND r.next_retry_at IS NULL
		  AND (r.deadline_at IS NULL OR r.deadline_at > now())
		  AND (r.expires_at IS NULL OR r.expires_at > now())
		LIMIT 1
	 ) r)
) found`

// takeTurns puts events with a known run order in claim order. The first run of each project goes
// before the second of any, and within a turn the order is that of the runs. first is the turn
// the projects start at.
func takeTurns(events []pgQueCandidate, first int32) {
	slices.SortStableFunc(events, compareRunOrder)
	next := map[string]int32{}
	for i := range events {
		turn, ok := next[events[i].projectID]
		if !ok {
			turn = first
		}
		events[i].turn = turn
		next[events[i].projectID] = turn + 1
	}
	if len(next) > 1 {
		slices.SortStableFunc(events, compareClaimOrder)
	}
}

// projectsInReach are the projects with an event in the batch, when it is in claim order. Every
// one of them has an event in this turn or the next, so the rest is not read.
func (b *pgQueActiveBatch) projectsInReach() []string {
	seen := map[string]struct{}{}
	var projects []string
	for _, events := range [][]pgQueCandidate{b.Ready, b.Early} {
		for i := range events {
			if events[i].turn > b.turn+1 {
				break
			}
			if _, ok := seen[events[i].projectID]; !ok {
				seen[events[i].projectID] = struct{}{}
				projects = append(projects, events[i].projectID)
			}
		}
	}
	return projects
}

// lookIsDue reports whether the claim should look ahead before it takes its slice: the batch has
// more events than the claim, and has had for a while. state.mu is held.
func (s *pgQueRouteState) lookIsDue(request *pgQueSliceRequest) bool {
	return s.manyProjects && request.ProjectID == "" && !request.Holding && !s.looking &&
		len(s.activeBatch.Ready) > request.Size && !time.Now().Before(s.nextLook)
}

// lookAhead adds queued runs of other projects than those given to the batch. The caller was told
// to by takeSlice, and no other claim does it meanwhile. A look that fails leaves the claim with
// the batch. The query runs without state.mu.
func (q *PgQueQueue) lookAhead(ctx context.Context, state *pgQueRouteState, batch *pgQueActiveBatch, projects []string) {
	began := time.Now()
	found, err := q.readAhead(ctx, projects)
	q.logBackgroundError(ctx, "look_ahead", "pgque look ahead failed", err)

	state.mu.Lock()
	defer state.mu.Unlock()
	state.looking = false
	if len(found) > 0 {
		state.lookGap = pgQueLookGap
	} else {
		state.lookGap = min(2*max(state.lookGap, pgQueLookGap), pgQueLookIdleGap)
	}
	state.nextLook = time.Now().Add(max(state.lookGap, pgQueLookRest*time.Since(began)))
	if err == nil && state.activeBatch == batch && !batch.Closing {
		batch.addEarly(found)
	}
}

func (q *PgQueQueue) readAhead(ctx context.Context, projects []string) (found []pgQueCandidate, err error) {
	sender, ok := q.db.(batchSender)
	if !ok {
		return nil, errors.New("pgque look ahead: db does not support batches")
	}
	var batch pgx.Batch
	batch.Queue(pgQueLookIndexOnlySQL)
	batch.Queue(pgQueLookSQL, projects, pgQueLookRunsPerJob)
	results := sender.SendBatch(ctx, &batch)
	defer func() {
		if closeErr := results.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("pgque look ahead: %w", closeErr)
		}
	}()
	if _, err := results.Exec(); err != nil {
		return nil, fmt.Errorf("pgque look ahead settings: %w", err)
	}
	rows, err := results.Query()
	if err != nil {
		return nil, fmt.Errorf("pgque look ahead: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		event := pgQueReadyEvent{RouteKey: pgQueHTTPRouteKey}
		var createdAt time.Time
		var projectID string
		if err := rows.Scan(&event.RunID, &event.Generation, &event.Priority, &createdAt, &projectID); err != nil {
			return nil, fmt.Errorf("pgque look ahead scan: %w", err)
		}
		found = append(found, pgQueCandidate{
			Message: pgQueMessage{Payload: marshalPgQueReadyEventText(event)}, Event: event, early: true,
			priority: event.Priority, createdAt: createdAt.UnixMicro(), projectID: projectID,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgque look ahead rows: %w", err)
	}
	return found, nil
}

// addEarly gives runs found ahead of their events a turn from the present one on.
func (b *pgQueActiveBatch) addEarly(found []pgQueCandidate) {
	if len(found) == 0 {
		return
	}
	takeTurns(found, b.turn)
	b.Early = append(b.Early, found...)
	slices.SortStableFunc(b.Early, compareClaimOrder)
}

// takeFirst removes the first n events from Ready and Early together, in claim order.
func (b *pgQueActiveBatch) takeFirst(n int) []pgQueCandidate {
	if len(b.Early) == 0 {
		n = min(n, len(b.Ready))
		taken := b.Ready[:n:n]
		b.Ready = b.Ready[n:]
		b.noteTurn(taken)
		return taken
	}
	n = min(n, len(b.Ready)+len(b.Early))
	taken := make([]pgQueCandidate, 0, n)
	for len(taken) < n {
		from := &b.Ready
		if len(b.Ready) == 0 || (len(b.Early) > 0 && compareClaimOrder(b.Early[0], b.Ready[0]) < 0) {
			from = &b.Early
		}
		taken = append(taken, (*from)[0])
		*from = (*from)[1:]
	}
	b.noteTurn(taken)
	return taken
}

// noteTurn moves the batch on to the turn of the last event taken.
func (b *pgQueActiveBatch) noteTurn(taken []pgQueCandidate) {
	if len(taken) > 0 {
		b.turn = max(b.turn, taken[len(taken)-1].turn)
	}
}

// withoutEarly drops the runs found ahead of their events from what a claim returns to PgQue:
// their own events are still to be read.
func withoutEarly(events []pgQueCandidate) []pgQueCandidate {
	return slices.DeleteFunc(slices.Clone(events), func(c pgQueCandidate) bool { return c.early })
}
