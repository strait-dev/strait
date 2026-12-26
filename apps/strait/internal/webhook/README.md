# webhook

Durable outbound webhook delivery and inbound signature checks. A delivery is a row in
`webhook_deliveries`; the `DeliveryWorker` claims due rows with a lease, POSTs each to its endpoint
with a signed body, and writes the outcome: delivered, rescheduled with backoff, dead (the
dead-letter state), or canceled when its subscription is gone or off. Rows are written by the store in the transactions
that change what they announce (run moves, the outbox relay's sinks) and by the API; `cmd/strait` runs the worker in
`engine` and `all` modes, and `internal/rest` calls `ValidateSignature` for inbound event sources.

## Interface

- `NewDeliveryWorker(store, logger, opts...)` (also named `NewEventNotifier`, the type alias
  `EventNotifier`), then `RunWorker(ctx, pollInterval)`, `Wake()` and `Shutdown(ctx)`. Options set
  concurrency, per-host concurrency, the circuit breaker, metrics, the ClickHouse exporter, payload
  limit, transport sizing, URL batching, the secret decryptor, the project secrets and `WithAllowPrivateEndpoints`.
- `DeliveryStore`: the four store calls the worker needs, `GetWebhookSubscriptionSending` among them. `store.Queries`
  is the adapter.
- `ProjectWebhookSecrets` (`WithProjectWebhookSecrets`): the webhook secret of a project, which signs the deliveries of no
  subscription: job webhooks and the announcements of event waits.
- `WebhookCircuitBreaker`: `CanDeliver`, `RecordSuccess`, `Reachable`, `Release`, `RecordFailure`,
  `OpenFor`, `Sync`. `NewRedisWebhookCircuitBreaker` keeps the per-endpoint open flag in Redis and
  the counts per node.
- `ValidateSignature(algorithm, secret, body, header)` for `hmac-sha256`, `stripe-v1` and
  `github-sha256`; an empty secret is `crypto.ErrMissingSecret`. `ValidateSignatureForReplay` does
  the same and returns canonical material for a replay key, so reordering or adding ignored
  `stripe-v1` components cannot evade replay protection. `ComputeHMACSHA256` and
  `ComputeTimestampedHMACSHA256` sign.
- Request headers a receiver may rely on: `X-Strait-Signature` (`v1=<hmac>`), `X-Strait-Signature-Old`
  during a secret rotation grace, `X-Strait-Timestamp`, `X-Strait-Delivery-ID`, `X-Strait-Attempt`,
  `X-Strait-Idempotency-Key` (stable per delivery and attempt), `X-Strait-Replay-Key` (stable per
  delivery), `X-Strait-Dedupe-Key` (stable per fact announced), and `X-Strait-Batch` for URL batches.
  `Traceparent` carries the span of the attempt, in the trace of the run the event is about. A URL batch has a trace
  of its own that links to each delivery.

## Hides

How rows are claimed and how many requests run at once, how outcomes are grouped into one write,
the circuit breaker's shared state, backoff and jitter, and transport tuning.

## Seams

- `DeliveryStore` and `batchOutcomeStore`: real; Postgres in production, fakes in unit tests.
- `WebhookCircuitBreaker`: real; the Redis adapter and a no-op when disabled.
- `ProjectWebhookSecrets`: hypothetical; a fake in unit tests. It returns secrets in the clear, so the store decrypts.
- `SecretDecryptor`: signing secrets are stored encrypted; the worker decrypts before it signs.

## Edges

Imports `clickhouse`, `crashpoint`, `crypto`, `deadletter`, `domain`, `httputil`, `publicid`, `redisadapter`, `store`
and `telemetry`. Imported by `internal/rest` and `cmd/strait`.

## Data

Reads and writes `webhook_deliveries` and reads webhook subscription secrets. It marks the event
trigger's notify status when a delivery of a wait ends. It owns no table of the schema.

## How it works

1. **Claim.** A pass takes only what it can start at once: a free worker slot and a free place in
   the per-host bulkhead (`defaultHostConcurrency` requests to one host from one node). The claim is a
   lock-free read followed by key-ordered locks and a check
   ([specs/rowclaim](../../specs/rowclaim/README.md), [specs/webhookclaim](../../specs/webhookclaim/README.md)).
   It leases the rows for two minutes, covering one attempt and the write of its outcome. It takes nothing while
   deliveries are paused (`store.PauseDeliveries`), and no row that waits for the approval of its URL
   (`waiting_for`, [specs/webhookreview](../../specs/webhookreview/README.md)). Neither uses an attempt.
2. **Follow the subscription.** A delivery of a subscription reads it once before the send: its address, whether it is
   on, and its secrets. A delivery of a subscription that is deleted or off is canceled with the reason in `last_error`,
   `store.ErrWebhookDeliveryUnsubscribed` or `store.ErrWebhookDeliverySubscriptionOff`. One whose subscription has
   another address is put back, due at once, and its outcome takes the new address. None of them sends a request, uses
   an attempt, or reaches the breaker, the dead letters or the delivery analytics. Deliveries of no subscription go
   where they were made for.
3. **Guard.** The circuit breaker is asked per tenant and endpoint; an open endpoint is released and
   its rows wait. A 429 never counts against it, a 5xx does. `WithRequireTLS` rechecks stored destinations
   at send time when the deployment requires https. The SSRF-guarded transport (`httputil.NewExternalTransport`) refuses private addresses unless
   `WithAllowPrivateEndpoints` is set, and metadata and link-local ones always, on every hop, and a 3xx is a failure, not a redirect.
4. **Send.** The body is signed with the current secret of the subscription, or of the project for a delivery of none
   (and the old one during a rotation grace) and POSTed. A batch of which one project has a secret is sent one by one. A 2xx is delivered; 1xx, 429, 5xx and transport errors retry; other
   4xx and any 3xx are dead at once. A `Retry-After` lengthens the wait, never shortens it, and is capped at the
   backoff cap of 30 minutes.
5. **Outcome.** The result goes through the `outcomeWriter`, which groups outcomes that arrive while
   a write is running into the next write (one statement for the batch, one per row as the fallback).
   Each row is fenced on its claim, so a delivery whose lease expired changes nothing.
6. **Backoff.** Exponential, linear or fixed by the subscription's retry policy, with 20 percent
   jitter, until `deadletter.Exhausted(attempts, max)` makes the row dead and Sentry records it.

## Invariants and gotchas

- **Ids get their prefix as a request is built** (`publicid`), in the headers, in the body and in the items of a batch.
  The row keeps UUIDs, and so do the dedupe key and the keys made with a secret. Without a secret
  `X-Strait-Idempotency-Key` and `X-Strait-Replay-Key` show the public delivery id.
- A row is `delivered` only after the endpoint accepted it, and a late outcome from a lost claim
  changes nothing. Delivery is at least once: a kill after the send and before the outcome write
  sends again, so receivers must drop repeats by `X-Strait-Dedupe-Key`. `X-Strait-Idempotency-Key`
  changes with the attempt and does not catch a retry.
- The delete of a subscription cancels its pending deliveries, claimed ones too, in the delete's transaction. A request
  already under way can still arrive, signed. A delivery queued during the delete is canceled when the worker finds
  no secret to sign with: nothing of a subscription ever leaves unsigned.
- A delivery of a subscription goes to the address the subscription has when it is sent. A change of address moves the
  pending deliveries that no node holds in its transaction, and the review of URLs looks at each again (the trigger
  `webhook_deliveries_await_approval_again`). A claimed one keeps its address while its request may be in the air: at
  most that request goes to the old address, and the outcome of a pending one takes the new address. A subscription
  that is turned off stops its deliveries at the send, not at the change: one that is on again by then is sent.
- A job webhook or wait announcement leaves unsigned only when its project has made no secret. A secret that cannot be
  read fails the attempt, which is tried again.
- A row keeps the first 2 KB of the last answer in `last_response_body`, without what Postgres cannot store as text.
  The API does not return it.
- The dedupe key is a plain hash, not keyed by the secret, so rotating the secret between two
  requests does not change it. Do not mix the secret into it.
- The breaker keeps counts per node and shares only an expiring open flag per endpoint through
  `internal/redisadapter`. A Redis outage leaves each node on its own readings, and failed store
  calls back off for five seconds, so Redis never holds back deliveries.
- A shutdown drains in-flight attempts up to the drain deadline, then cancels requests and waits
  `abortGrace`; an outcome already decided is written even then.
- A request that panics stops the worker: `RunWorker` cancels the other requests and raises the panic
  again. A batch too large to send together is sent one by one, and a panic there passes over none.
- Do not log a payload or a secret; log the host through `extractDomain`.

## Testing

- Unit tests with fakes cover signing (including fuzz), the breaker, backoff, headers and the
  outbound security guards. Integration tests (`-tags integration`) run claims and delivery
  against Postgres: `webhook_integration_test.go`, `pause_integration_test.go`, `review_integration_test.go`,
  `delivery_load_integration_test.go`.
- Crash tests in `internal/crash/delivery_kills_test.go` kill at `WebhookAfterClaim` and
  `WebhookAfterSend` and compare what reached the receiver with the delivery rows (EVT prefix), and `delivery_takeover_test.go` has
  another node send what a dead one held.
- Specs: `webhooks`, `webhookclaim`, `webhookreview`, `webhookbreaker`, `rowclaim` and the relay's `outbox`.

## Changing it

A new header or a change to signing also changes the user docs (`apps/docs/concepts/webhooks.mdx`)
and the receiver examples. A new outcome state changes `internal/domain`, the store, the spec in
`specs/webhooks` and the crash comparison. A new crash point goes in `internal/crashpoint`.
