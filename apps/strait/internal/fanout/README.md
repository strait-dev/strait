# fanout

Queues one delivery row for each receiver of an event, for the events a background pass or the
pipeline engine announces itself: approval requests, decisions, expiries and reminders, cost
anomalies, and SLO budget warnings. It sends nothing; the notification and webhook workers send
the rows. Events that go through the outbox are fanned out by the relay in `events`, not here.

## Interface

- `Notifications(ctx, rows, deliveries)`: one notification row per delivery. The caller names the
  channel, project, event type and payload; the status and attempt budget are filled in, in place.
  When the store supports `NotificationBatchStore`, the rows go in one statement; a failed batch
  falls back to one write per row.
- `Webhooks(ctx, rows, deliveries)`: one webhook row per delivery, due at once on the exponential
  policy. The caller names the subscription, project, URL and payload; the ID is filled in too.
- Both return when every row was tried, with `errs[i]` the failure of `deliveries[i]`. A failed row
  is not tried again and stops no other; the caller logs it.
- `NotificationStore`, `NotificationBatchStore`, `WebhookStore`: one method each.
  `*store.Queries` satisfies all three.

Who receives (subscribed, active, in the run's environment) is the caller's rule.

## Hides

The attempt budget of a row, whether notification rows travel as one batch, and how many
single-row writes are in flight at once.

## Seams

`NotificationStore`, `NotificationBatchStore` and `WebhookStore`: `*store.Queries` in production,
fakes in tests. Real.

## Edges

Imports `domain` and `store`. Imported by `scheduler` and `pipelines`.

## Data

Writes `notification_deliveries` and `webhook_deliveries` through the store.

## How it works

1. A notification fan-out whose store has `CreateNotificationDeliveries` writes every row in one
   statement, which uses one connection whether or not the context carries a transaction.
2. If that statement fails, or the store has no batch method, rows are written one at a time,
   at most four at once.
3. A transaction on the context (a request's) is one connection, so fallback rows are written one
   after another.
4. The call returns after the last write.

## Invariants and gotchas

- The rows of one call are written in no particular order. Each receiver has one of them, and a
  call returns before the next event's call starts, so a receiver's events stay in order.
- Writing side by side on a request's transaction fails with `conn busy`, and the rows are lost.
- A failed batch write is retried one row at a time, so a bad row keeps its own error and the
  good rows are not lost. A deduplicated batch row stays skipped, as a single write does.
- The end of the caller's context stops no row from being tried, though the store may refuse it. A
  write that panics raises the panic in the caller once every row was tried.
- A row carries no key against a repeat: an event announced twice is queued twice.

## Testing

Unit tests with slow fake stores under `synctest`, including the batch store, its fallback and
transaction contexts, and integration tests on a real database for batch records, statement
count, fallback row attribution and a request transaction. The scenario IDs are `EVT-325` to
`EVT-327`; the callers hold `EVT-321` to `EVT-324`.

## Changing it

Update the callers, this README and, when what is delivered changes, `apps/docs`.
