# logdrain

Forwards records to endpoints a customer configures. The run log drain sends the events of finished
runs to each of a project's log drains; the audit SIEM drain forwards Record entries the event relay
hands it. `cmd/strait` runs both in `engine` and `all` mode.

## Interface

- `NewWorker(DrainStore, *Service, interval)` returns the run log drain. `Run(ctx)` sends until
  `ctx` ends or `Stop` is called, then waits up to 10 s for requests in flight. `Wake` makes it look
  for new runs now; `cmd/strait` calls it on `wake.LogDrainQueue`. `WithEventsCounter` counts
  events by `success`, `error`, and `dead`.
- `Service.DrainBatch(ctx, drain, events)` sends a batch in the shape of the drain's type (`shape.go`): one JSON
  array for `http`, and for `datadog` and `splunk` as many requests as the vendor's limits ask for. Each
  request has the drain's authentication and an `Idempotency-Key` that is the same for the same drain and events. Each line is the timeline entry, then
  `event_id`, `seq` and `version` of the outbox event that announced the run's end. `DrainRunEvents` sends
  entries that have no such event.
  `WithRetryBackoff` adds retries inside the call. `NewService(guard)` takes the SSRF guard: the server
  passes `httputil.Allowing(list)` with the private destinations an operator listed
  (`LOG_DRAIN_ALLOWED_PRIVATE_HOSTS`, read once at startup by `cmd/strait`); with no list every
  private and loopback endpoint is refused, at registration and again on every dial.
- `DrainStore`: claim, read, pin, advance, defer, drop overdue runs, stop, and sweep. Every write for a claimed
  drain names the claim's lease token and does nothing without it.
- `IsProtectedHeader(name)`: reports whether a drain's custom auth header is one Strait owns and
  refuses to let user configuration override.

Delivery is at least once, in feed order, with one request in flight per drain across all nodes.

## Hides

How batches are bounded and split, the backoff, which answers are given up on, and the leases.

## Seams

- `DrainStore`: `store.Queries` and an in-memory store in the tests. Real.
- The endpoint check (`Service.validate`) and the transport both come from the `Guard` given to
  `NewService`; tests replace the check on the value, not through a package variable.

## Edges

Imports `crashpoint`, `deadletter`, `domain`, `httputil`, `store` and `telemetry`. Imported by `rest` and `cmd/strait`.

## Data

Owns `log_drain_cursors`. Reads and deletes `log_drain_feed`, which only the event relay writes; the
relay also writes `log_drain_cursors.fed_seq` in the statement that appends the feed.
Reads `log_drains`, `runs`, and `run_events`, and sets `log_drains.enabled` to false when it stops a drain.

## How it works

The models are `specs/logdrain/LogDrain.tla` and `specs/logdrainpending/LogDrainPending.tla`.

1. The relay appends each finished run of a project that has a log drain to `log_drain_feed`, and in
   the same statement sets `fed_seq` on the cursor row of each drain of that project, creating the
   row if the drain has none.
2. When woken by a committed feed, when a send of its own ends, and every interval, a node claims
   up to 25 drains that are behind their feed (`fed_seq > last_seq`, read through
   `idx_log_drain_cursors_behind`), the longest unserved first. The claim leases the cursor for 2
   minutes and stores where the batch ends: at most 100 runs. Its cost follows the drains behind,
   not the drains that exist. The claim picks its drains without a lock, locks them in key
   order, checks them again and writes the lease only while `last_seq` is what it read, so two
   nodes never take the same drain and no lock waits in a cycle. A claim waits for a relay pass
   that holds the drain's cursor row, which lasts one batch.
3. The node reads the batch's events in one query, leaving out the levels the drain's
   `level_filter` does not name. A batch left with no event moves the cursor and sends nothing. Over
   1,000 events it ends the batch earlier and stores that end before it sends. A run over the bound
   on its own is sent whole.
4. On success the cursor moves to the end of the batch. A failure keeps the cursor and the batch,
   and the drain waits: 1 s, doubling to 5 minutes. A `400`, `413`, or `422` halves the batch until
   the refused run is alone; that run, or a batch answered with another permanent status, is
   given up on: `RecordLogDrainDead` appends a `log_drain.runs_dropped` entry to the project's
   audit record, then the cursor passes it. If the entry cannot be written the batch is deferred
   with the usual backoff, so no run is passed unrecorded.
5. Every answer is stored with the cursor: `failing_since` starts at the first failed send and ends at
   the next accepted batch, and `last_error` is the text the API shows. When a send fails and the drain has
   failed for 7 days, `StopLogDrain` writes a `log_drain.stopped` entry and turns the drain off in one
   transaction. Turning it on again (`PATCH` with `enabled: true`) clears the state.
6. A claim is overdue when the drain works, and its whole batch waited over 7 days in which the drain had its
   chance. `DropOverdueLogDrainRuns` passes every such run with one `log_drain.runs_dropped` entry, in one
   transaction.
7. Every minute each node removes the feed rows every drain of the project has passed. A row over 7 days
   old goes only when no drain that is on needs it: the sweep first moves the cursor of a drain that is off,
   stopped or turned off by a person, past its old runs, whole batches only. It lists again a drain that has a fed row past both marks, which happens to a
   drain created while a relay pass ran, then sets `fed_seq = last_seq` on drains whose remaining
   rows are gone, so they leave the list. That write checks both marks are still what it read, so a run fed in
   between keeps its drain listed. `strait_log_drain_behind` reports how many drains remain behind.

## Invariants and gotchas

- **The ids of a line have their prefix, and the customer's `data` is sent as it was written.** The idempotency key of a
  batch is a hash over the UUIDs. The audit drain sends entries of the Record, whose hash is made over UUIDs, so they
  keep them. `X-Splunk-Request-Channel` is a UUID because Splunk takes nothing else.
- The cursor moves only after the endpoint accepted the batch or the give-up was recorded in the
  audit record. A give-up repeated after a lost lease records twice.
- A batch sent again holds the same events, so its `Idempotency-Key` is the same.
- A cursor over `event_outbox.seq` would skip rows: that number is taken before commit. The feed has
  its own, written by one relay pass at a time.
- `fed_seq` is written by the relay and the sweep, `last_seq` by the lease holder, so neither loses
  the other's write. A drain with no cursor row is not claimed until the relay feeds its project
  or a sweep lists it, at most a minute later; the migration backfilled the existing ones.
- A new drain receives runs fed after it was created. A disabled drain keeps its cursor, and feed
  rows are written while the project has any drain.
- A `500` is retried like other server errors for about an hour (20 attempts) before the batch is
  halved, so an outage gives nothing up quickly. An outage that answers only `500` still gives up
  every run in turn; each give-up is an audit entry and
  counts in `strait_log_drain_runs_given_up_total`. `502`, `503`, `504`, `408`, `429`, and transport
  errors are never given up on; the stop after 7 days of failing is their limit.
- Time the drain waited for Strait (a pause, no worker) is no time of failing: the claim moves `failing_since`
  forward by it, and starts `working_since` again. A backoff is time of failing.
- A `400`, `413` or `422` is about the content, so it neither starts nor ends the time of failing. A `401` or
  `403` gives the batch up and counts as failing.
- No run is removed by its age alone while its drain is on. A drain that is off passes its runs over 7 days
  old without an audit entry; `strait_log_drain_feed_expired_total` counts them.
- `last_error` is shown in the API, so `publicReason` builds it from the kind of failure and it never holds an
  address or a URL.
- Datadog answers `202` to a log older than 18 hours and then drops it, so an older line goes without its
  timestamp, and Datadog uses the time it arrived. The line keeps `created_at`.
- A batch of several requests that fails midway is sent again from its start. It is cut at the same places, so
  each request has the same `Idempotency-Key`.
- A run is read only when it belongs to the drain's project.
- The feed keeps the id, number and version of the run's event, because the outbox row is gone after a day. A row
  fed by an earlier version has only the version, so its lines leave `event_id` and `seq` out.
- Errors and logs never carry a drain's credentials or the query of its URL. Redirects are not
  followed, and the endpoint is checked against the SSRF guard before every request.
- `level_filter` matches in any case, and an event with no level is `info`. It applies to the whole
  timeline, state changes included: those are `error` for `failed`, `timed_out` and `dead_letter`,
  `warn` for `canceled`, and `info` otherwise (`store.runTimelineEffect`). The API accepts only
  `domain.LogLevels`; each also matches its aliases (`domain.LogLevelSpellings`). A filter stored
  before that check may hold another name, which matches only entries spelled the same; the worker
  logs such a drain once.
- The audit SIEM drain buffers in memory and shares nothing with the cursor: entries of a node that is
  killed before they are sent are not sent again. The buffer holds several passes of the relay. When it is
  full, `Enqueue` waits for room, at most 2 s at once and a tenth of the time in all, so a slow endpoint
  holds the relay's other sinks up only that much; what still does not fit is dropped and counted
  (`strait_audit_siem_dropped_total`). A batch whose send
  panics is logged and dead-lettered with the reason `panic`, and the drain goes on.

## Testing

Unit tests drive the worker against an in-memory `DrainStore` and `httptest` endpoints.
`*_integration_test.go` runs it against PostgreSQL. `BenchmarkLogDrain` measures delivery with one
hanging endpoint; `BenchmarkClaimLogDrains` in `internal/store` measures the claim at 1,000 drains. Scenario ID prefix: `EVT`.

## Changing it

- A change to the claim, the batch end, or an outcome write starts in `specs/logdrain`. A change
  to what puts a drain on the claim's list or takes it off starts in `specs/logdrainpending`.
- A new column in `log_drains` that the send needs goes in the claim query too.
