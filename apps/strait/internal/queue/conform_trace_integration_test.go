//go:build integration

package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
)

// claimStage is one of the transactions a claim is made of. Each is a step of specs/claim and
// specs/returnbatch.
type claimStage string

const (
	stageReceive claimStage = "receive"
	stageClaim   claimStage = "claim"
	stagePark    claimStage = "park"
	stageReturn  claimStage = "return"
	stageAck     claimStage = "ack"
)

// stageOf names the transaction that begins with, or holds, the statement.
func stageOf(sql string) (claimStage, bool) {
	for marker, stage := range map[string]claimStage{
		"queue_receive(":          stageReceive,
		"WITH input AS (":         stageClaim,
		"INSERT INTO run_parked ": stagePark,
		"pgque.nack_many(":        stageReturn,
		"pgque.ack(":              stageAck,
	} {
		if strings.Contains(sql, marker) {
			return stage, true
		}
	}
	return "", false
}

// stagedPool is the database of one engine process of a test. It says when each transaction of a
// claim has committed, so the test can record it, and refuses one the test names, which is what a
// process that dies before it leaves behind.
type stagedPool struct {
	*pgxpool.Pool

	committed func(claimStage)
	refused   map[claimStage]bool
	// failed, when set, is called for each transaction that was refused.
	failed func(claimStage)
}

func (p *stagedPool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	stage, ok := stageOf(sql)
	if !ok {
		return p.Pool.Exec(ctx, sql, args...)
	}
	if p.refuse(stage) {
		return pgconn.CommandTag{}, fmt.Errorf("the test refuses the %s", stage)
	}
	tag, err := p.Pool.Exec(ctx, sql, args...)
	if err == nil {
		p.committed(stage)
	}
	return tag, err
}

func (p *stagedPool) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	for _, query := range b.QueuedQueries {
		stage, ok := stageOf(query.SQL)
		if !ok {
			continue
		}
		if p.refuse(stage) {
			// A batch on a canceled context is never sent, and every result is the error.
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			return p.Pool.SendBatch(canceled, b)
		}
		return &stagedResults{BatchResults: p.Pool.SendBatch(ctx, b), committed: func() { p.committed(stage) }}
	}
	return p.Pool.SendBatch(ctx, b)
}

// refuse says whether the test refuses the transaction, after it told the test so.
func (p *stagedPool) refuse(stage claimStage) bool {
	refused := p.refused[stage]
	if refused && p.failed != nil {
		p.failed(stage)
	}
	return refused
}

// stagedResults tells when its batch committed, which is when it closes without an error.
type stagedResults struct {
	pgx.BatchResults

	committed func()
}

func (r *stagedResults) Close() error {
	err := r.BatchResults.Close()
	if err == nil && r.committed != nil {
		committed := r.committed
		r.committed = nil
		committed()
	}
	return err
}

// readyEvent is a ready event of PgQue that the consumer has not finished.
type readyEvent struct {
	RunID      string `json:"run_id"`
	Generation int64  `json:"generation"`
	// Place is where the event is: queued for a later batch, in the unfinished batch, or waiting
	// for its redelivery.
	Place string `json:"-"`
	// Retry is how often the event was redelivered, or will have been once it comes back.
	Retry int `json:"-"`
}

const (
	eventQueued  = "queued"
	eventInBatch = "batch"
	eventRetried = "retry"
)

// unfinishedEvents reads the ready events of the HTTP route that the consumer has not finished,
// from the tables of PgQue: an event is done with once the last tick the consumer finished saw it.
func unfinishedEvents(ctx context.Context, consumer string) ([]readyEvent, error) {
	var events string
	if err := testDB.Pool.QueryRow(ctx,
		`SELECT queue_data_pfx FROM pgque.queue WHERE queue_name = $1`, httpQueueName()).Scan(&events); err != nil {
		return nil, fmt.Errorf("find the events: %w", err)
	}
	rows, err := testDB.Pool.Query(ctx, `
		WITH sub AS (
			SELECT s.* FROM pgque.subscription s
			JOIN pgque.queue q ON q.queue_id = s.sub_queue
			JOIN pgque.consumer c ON c.co_id = s.sub_consumer
			WHERE q.queue_name = $1 AND c.co_name = $2
		)
		SELECT e.ev_data,
		       CASE WHEN s.sub_batch IS NOT NULL AND pg_visible_in_snapshot(e.ev_txid, next.tick_snapshot)
		            THEN 'batch' ELSE 'queued' END,
		       COALESCE(e.ev_retry, 0)
		FROM sub s
		JOIN pgque.tick last ON last.tick_queue = s.sub_queue AND last.tick_id = s.sub_last_tick
		LEFT JOIN pgque.tick next ON next.tick_queue = s.sub_queue AND next.tick_id = s.sub_next_tick
		JOIN `+events+` e ON NOT pg_visible_in_snapshot(e.ev_txid, last.tick_snapshot)
		UNION ALL
		SELECT r.ev_data, 'retry', COALESCE(r.ev_retry, 0)
		FROM sub s JOIN pgque.retry_queue r ON r.ev_owner = s.sub_id AND r.ev_queue = s.sub_queue`,
		httpQueueName(), consumer)
	if err != nil {
		return nil, fmt.Errorf("read the events: %w", err)
	}
	var found []readyEvent
	var data, place string
	var retry int
	_, err = pgx.ForEachRow(rows, []any{&data, &place, &retry}, func() error {
		event := readyEvent{Place: place, Retry: retry}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			return fmt.Errorf("decode the event: %w", err)
		}
		found = append(found, event)
		return nil
	})
	return found, err
}

// requireRefused fails the test unless the model refuses the recorded run. Without the checker the
// test is skipped, as Conform does, and fails in CI there.
func requireRefused(t *testing.T, l *tracelog.Log, m tracelog.Model) {
	t.Helper()
	err := tracelog.Check(t.Context(), t.TempDir(), l, m)
	if errors.Is(err, tracelog.ErrNoChecker) {
		tracelog.Conform(t, l, m)
	}
	require.ErrorIs(t, err, tracelog.ErrNotAllowed)
}

// traceLine is one line of a recorded run, kept so that a test can change it.
type traceLine struct {
	action string
	params []any
	state  tracelog.State
}

func (l traceLine) addTo(t *testing.T, log *tracelog.Log) {
	t.Helper()
	if l.action == "" {
		log.See(l.state)
		return
	}
	require.NoError(t, log.Do(l.action, func() (tracelog.State, error) { return l.state, nil }, l.params...))
}

// changeLast is a copy of the recorded run with another state after its last step.
func changeLast(lines []traceLine, change func(tracelog.State)) []traceLine {
	changed := slices.Clone(lines)
	last := &changed[len(changed)-1]
	last.state = maps.Clone(last.state)
	change(last.state)
	return changed
}

// withLastLine is the log of changeLast.
func withLastLine(t *testing.T, lines []traceLine, change func(tracelog.State)) *tracelog.Log {
	t.Helper()
	var log tracelog.Log
	for _, line := range changeLast(lines, change) {
		line.addTo(t, &log)
	}
	return &log
}
