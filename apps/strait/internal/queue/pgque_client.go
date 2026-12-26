package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"strait/internal/store"
)

const pgQueReadyEventType = "run.ready"

type pgQueClient struct {
	db           store.DBTX
	consumerName string
}

func (q *PgQueQueue) pgque(db store.DBTX) pgQueClient {
	return pgQueClient{
		db:           db,
		consumerName: q.cfg.ConsumerName,
	}
}

func (c pgQueClient) sendText(ctx context.Context, queueName, eventType, payload string) error {
	if _, err := c.db.Exec(ctx, `SELECT pgque.send($1, $2, $3::text)`, queueName, eventType, payload); err != nil {
		return fmt.Errorf("pgque send: %w", err)
	}
	return nil
}

func (c pgQueClient) sendTextBatch(ctx context.Context, queueName, eventType string, payloads []string) error {
	if len(payloads) == 0 {
		return nil
	}
	if _, err := c.db.Exec(ctx, `SELECT pgque.send_batch($1, $2, $3::text[])`, queueName, eventType, payloads); err != nil {
		return fmt.Errorf("pgque send batch: %w", err)
	}
	return nil
}

func (c pgQueClient) receive(ctx context.Context, queueName string, maxReturn int) ([]pgQueMessage, error) {
	rows, err := c.db.Query(ctx, `
		SELECT msg_id, batch_id, payload
		FROM queue_receive($1, $2, $3)`, queueName, c.consumerName, maxReturn)
	if err != nil {
		return nil, fmt.Errorf("pgque receive: %w", err)
	}
	defer rows.Close()

	var messages []pgQueMessage
	for rows.Next() {
		var msg pgQueMessage
		if err := rows.Scan(&msg.ID, &msg.BatchID, &msg.Payload); err != nil {
			return nil, fmt.Errorf("pgque receive scan: %w", err)
		}
		messages = append(messages, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgque receive rows: %w", err)
	}
	return messages, nil
}

// pgQueConsumerLagSQL is how many ticks the consumer has not yet taken a batch of.
const pgQueConsumerLagSQL = `
		SELECT GREATEST(
			COALESCE(max(t.tick_id), 0) - COALESCE(max(s.sub_last_tick), 0),
			0
		)` + pgQueConsumerLagFrom

const pgQueConsumerLagFrom = `
		FROM pgque.queue q
		LEFT JOIN pgque.consumer co
		  ON co.co_name = $2
		LEFT JOIN pgque.subscription s
		  ON s.sub_queue = q.queue_id
		 AND s.sub_consumer = co.co_id
		LEFT JOIN pgque.tick t
		  ON t.tick_queue = q.queue_id
		WHERE q.queue_name = $1`

// pgQueLagAfterReceiveSQL is pgQueConsumerLagSQL for the transaction of a receive. A receive that handed out no
// batch then commits without waiting for the disk (pgQueAsyncCommit). One that did stays durable: the id of a
// batch comes from a sequence, which a crash would set back, and the ack of a batch whose receive was lost could
// then close, unread, a later batch that got the same id.
const pgQueLagAfterReceiveSQL = `
		SELECT GREATEST(
			COALESCE(max(t.tick_id), 0) - COALESCE(max(s.sub_last_tick), 0),
			0
		), CASE WHEN count(s.sub_batch) = 0 THEN ` + pgQueAsyncCommit + ` END` + pgQueConsumerLagFrom

// pgQueAsyncCommit makes the transaction of the statement commit without waiting for its WAL to reach the disk. A crash
// of the database can lose the last such commits, never one that a later durable commit followed. So it is only
// for what a claim can do again:
//   - A lost ack leaves the batch active. It is handed out again, and the claim statement drops the events whose
//     run it moved: claims, parkings and nacks are durable and were committed before the ack. A process
//     that is killed before its ack leaves the same state.
//   - A lost tick leaves its events for the next tick. No receive of it is left either, as those came later.
//   - A lost receive of an empty batch leaves a batch nobody holds, to be read as empty again.
//
// It must not run in a transaction of the caller, whose other writes would be at risk too.
const pgQueAsyncCommit = `set_config('synchronous_commit', 'off', true)`

func (c pgQueClient) consumerLag(ctx context.Context, queueName string) (int64, error) {
	var lag int64
	if err := c.db.QueryRow(ctx, pgQueConsumerLagSQL, queueName, c.consumerName).Scan(&lag); err != nil {
		return 0, fmt.Errorf("pgque consumer lag: %w", err)
	}
	return lag, nil
}

// receiveWithLag receives and reads the consumer lag in one round trip and one transaction, so
// a claim that finds nothing costs one commit and not one for each statement. The lag is read
// whether or not the receive found events, because the caller needs it only when it did not and
// cannot know that beforehand; it is one small statement. The bool is false when the handle
// cannot send a batch, and nothing ran. The tick that precedes a claim is not part of this
// transaction: the receive must see a tick that was committed before it.
func (c pgQueClient) receiveWithLag(ctx context.Context, queueName string, maxReturn int) (messages []pgQueMessage, lag int64, ran bool, err error) {
	sender, ok := c.db.(batchSender)
	if !ok {
		return nil, 0, false, nil
	}
	batch := &pgx.Batch{}
	batch.Queue(`SELECT msg_id, batch_id, payload FROM queue_receive($1, $2, $3)`, queueName, c.consumerName, maxReturn)
	batch.Queue(pgQueLagAfterReceiveSQL, queueName, c.consumerName)
	results := sender.SendBatch(ctx, batch)
	defer func() {
		if closeErr := results.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("pgque receive: %w", closeErr)
		}
	}()
	rows, err := results.Query()
	if err != nil {
		return nil, 0, true, fmt.Errorf("pgque receive: %w", err)
	}
	for rows.Next() {
		var msg pgQueMessage
		if err := rows.Scan(&msg.ID, &msg.BatchID, &msg.Payload); err != nil {
			rows.Close()
			return nil, 0, true, fmt.Errorf("pgque receive scan: %w", err)
		}
		messages = append(messages, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, true, fmt.Errorf("pgque receive rows: %w", err)
	}
	if err := results.QueryRow().Scan(&lag, nil); err != nil {
		return nil, 0, true, fmt.Errorf("pgque consumer lag: %w", err)
	}
	return messages, lag, true, nil
}

// ack finishes the batch, after every claim of it committed. It commits by itself (pgQueAsyncCommit).
func (c pgQueClient) ack(ctx context.Context, batchID int64) error {
	if _, err := c.db.Exec(ctx, `SELECT `+pgQueAsyncCommit+`, pgque.ack($1)`, batchID); err != nil {
		return fmt.Errorf("pgque ack: %w", err)
	}
	return nil
}

// nackMany returns events of one batch for redelivery after delay. pgque.nack
// takes one event a call; nack_many is Strait's addition to the vendored SQL.
func (c pgQueClient) nackMany(ctx context.Context, batchID int64, msgIDs []int64, delay time.Duration, reason string) error {
	interval := pgtype.Interval{Microseconds: delay.Microseconds(), Valid: true}
	if _, err := c.db.Exec(ctx, `SELECT pgque.nack_many($1, $2::bigint[], $3::interval, $4)`,
		batchID, msgIDs, interval, reason,
	); err != nil {
		return fmt.Errorf("pgque nack: %w", err)
	}
	return nil
}

// redeliverRetries moves a few events whose nack delay has passed back to their
// queue and returns how many it moved.
func (c pgQueClient) redeliverRetries(ctx context.Context) (int, error) {
	var moved int
	if err := c.db.QueryRow(ctx, `SELECT queue_maint_retry_events()`).Scan(&moved); err != nil {
		return 0, fmt.Errorf("pgque redeliver retries: %w", err)
	}
	return moved, nil
}

// createQueue creates the PgQue queue when it does not exist. pgque.create_queue
// checks for the queue and then inserts it, so two processes creating the same
// queue at once both pass the check and the loser fails on the unique queue
// name. A transaction-scoped advisory lock keyed on the queue name, taken in
// the same statement ahead of the create, makes the second creator wait for the
// first to commit and then find the queue. The lock is released when the
// statement's transaction ends, or with the caller's transaction when there is
// one.
func (c pgQueClient) createQueue(ctx context.Context, queueName string) error {
	if _, err := c.db.Exec(ctx, `
		WITH guard AS MATERIALIZED (
			SELECT pg_advisory_xact_lock(hashtextextended('strait.pgque.create_queue:' || $1::text, 0))
		)
		SELECT pgque.create_queue($1) FROM guard`, queueName); err != nil {
		return fmt.Errorf("pgque create queue %s: %w", queueName, err)
	}
	return nil
}

func (c pgQueClient) setQueueConfig(ctx context.Context, queueName, key, value string) error {
	if _, err := c.db.Exec(ctx, `SELECT pgque.set_queue_config($1, $2, $3)`, queueName, key, value); err != nil {
		return fmt.Errorf("pgque configure queue %s %s: %w", queueName, key, err)
	}
	return nil
}

// registerConsumer subscribes the consumer to the queue. pgque.register_consumer looks for the
// consumer and then inserts it, and a consumer name is unique across every queue, so the lock
// that makes concurrent first registrations wait is keyed by the consumer name, not the queue.
// It ends with the statement's transaction.
func (c pgQueClient) registerConsumer(ctx context.Context, queueName string) error {
	if _, err := c.db.Exec(ctx, `
		WITH guard AS MATERIALIZED (
			SELECT pg_advisory_xact_lock(hashtextextended('strait.pgque.register_consumer:' || $2::text, 0))
		)
		SELECT pgque.register_consumer($1, $2) FROM guard`, queueName, c.consumerName); err != nil {
		return fmt.Errorf("pgque register consumer %s: %w", queueName, err)
	}
	return nil
}

func (c pgQueClient) ticker(ctx context.Context, queueName string) error {
	if _, err := c.db.Exec(ctx, `SELECT pgque.ticker($1)`, queueName); err != nil {
		return fmt.Errorf("pgque ticker %s: %w", queueName, err)
	}
	return nil
}

// tickerAll runs the ticker of every queue and returns how many of them made a tick.
func (c pgQueClient) tickerAll(ctx context.Context) (int64, error) {
	var ticked int64
	if err := c.db.QueryRow(ctx, `SELECT pgque.ticker()`).Scan(&ticked); err != nil {
		return 0, fmt.Errorf("pgque ticker all: %w", err)
	}
	return ticked, nil
}

// forceTick forces the queue's next tick and runs its ticker in one statement, which commits by itself
// (pgQueAsyncCommit).
func (c pgQueClient) forceTick(ctx context.Context, queueName string) error {
	if _, err := c.db.Exec(ctx, `SELECT `+pgQueAsyncCommit+`, queue_force_tick($1)`, queueName); err != nil {
		return fmt.Errorf("pgque force tick %s: %w", queueName, err)
	}
	return nil
}

func (c pgQueClient) rotateTablesStep1(ctx context.Context, queueName string) error {
	if _, err := c.db.Exec(ctx, `SELECT queue_maint_rotate_step1($1)`, queueName); err != nil {
		return fmt.Errorf("pgque maintain rotate step1 %s: %w", queueName, err)
	}
	return nil
}

func (c pgQueClient) rotateTablesStep2(ctx context.Context) error {
	if _, err := c.db.Exec(ctx, `SELECT queue_maint_rotate_step2()`); err != nil {
		return fmt.Errorf("pgque maintain rotate step2: %w", err)
	}
	return nil
}
