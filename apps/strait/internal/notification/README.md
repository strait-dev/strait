# notification

Delivery of notifications to a project's channels: Slack, Discord, email (Resend), PagerDuty, and a
signed webhook. A notification is a row in `notification_deliveries` written by the store in the transaction of the event it announces (the outbox relay's notification sink); the `Worker` leases
due rows, sends each through the `ChannelSender` of its channel type, and records the outcome.
`cmd/strait` starts one worker per `engine` or `all` process.

## Interface

- `NewWorker(store, client, guard, webhookOptions...)` and `NewWorkerWithEmail(store, client, guard,
  emailClient, fromEmail, ...)`, where `guard` is the `httputil.Guard` of every HTTP channel; `RegisterSender(channelType, sender)` adds or replaces a sender; `Start(ctx)`
  runs the loop; `Wake()` makes it look for due rows now, and `cmd/strait` calls it on
  `wake.NotificationQueue`; `Stop()` ends the loop and waits for sends in flight.
- `ChannelSender.Send(ctx, channel, delivery) error`: one method, one adapter per channel type
  (`SlackSender`, `DiscordSender`, `EmailSender`, `PagerDutySender`, `WebhookSender`). `EmailClient` is the seam under
  the email sender; `ResendClient` is its adapter.
- `ValidatePagerDutyConfig` is the check of a PagerDuty config for `internal/rest` and for the sender.
- `WithWebhookRetryPolicy` takes a `guard.RetryPolicy` of tick, which PagerDuty follows too, and its zero value sends once.
  `WithAllowPrivateEndpoints` tunes a `WebhookSender` built on its own; a `Worker` takes its guard from
  the constructor.
- A `Send` error is a failed attempt; the worker decides retry or dead letter.

## Hides

How rows are leased, the backoff schedule, payload shaping per channel, and the HTTP clients.

## Seams

- `ChannelSender`: real, five adapters plus fakes in tests.
- `EmailClient`: real seam with one production adapter (`ResendClient`) and test fakes.
- `store.NotificationStore`: Postgres in production.

## Edges

Imports `crashpoint`, `crypto`, `deadletter`, `domain`, `httputil`, `publicid`, `store` and `telemetry`. Imported
by `cmd/strait`, and by `internal/rest` for the checks of a channel.

## Data

Reads and writes `notification_deliveries` and reads `notification_channels` through the store.
The webhook sender signs each request with the channel's secret (`crypto.SignWebhookRequest`).

## How it works

1. On a wake, when a slot frees, every 5 s, and once at start, the worker claims as many due
   deliveries as it has free slots, with a two-minute lease. A retry waits for the poll. While an operator has paused deliveries
   (`store.PauseDeliveries`) the claim takes nothing, and what waits uses no attempt. The claim locks rows in key order and has a 30 s deadline, so a holder that never lets go
   ends one pass, not the loop ([specs/rowclaim](../../specs/rowclaim/README.md)).
2. Up to eight sends run at once on a node, and at most two of them go to one channel, so a receiver
   that hangs leaves six for the others. The claim is told what each channel is being sent
   (`store.NotificationRoom`): it leases no delivery that cannot start, and a channel with no room does
   not hide the deliveries behind it. Its next one is claimed when one of its sends ends. A delivery whose channel cannot be read, is disabled, or has a type
   with no sender is marked `failed` without a send and is not retried.
3. A success marks the row delivered. A failure schedules a retry with exponential backoff
   (30 s, 120 s, 480 s, and so on) until `deadletter.Exhausted(attempts, max)` marks it `failed` for good.
4. The outcome is written fenced on the lease. A lease that expired first changes nothing.
5. Payload text is cut at 2 KiB on a character boundary. Slack text escapes `&`, `<`, `>` so event
   text cannot open a mention or a link; Discord sends an empty `allowed_mentions.parse` list so
   event text cannot ping anyone.

## Invariants and gotchas

- **Ids get their prefix as a sender builds its message** (`publicid`), in a text too. The row keeps UUIDs, and so does
  the idempotency key of an email, which only the email service sees.
- Each send is a `notification.Send` span in the trace of its event, and every HTTP sender puts it in
  `Traceparent`. A send that fails marks the span with `send_failed`, `channel_disabled` or
  `channel_unsupported`; the text is in `last_error` of the delivery.
- Delivery is at least once. A kill between the send and the outcome write sends again when the
  lease ends (`NotificationAfterSend`), so receivers must drop repeats by the delivery id: every webhook
  channel sends it as `X-Strait-Delivery-ID`, signed or not, email passes it to Resend as the
  idempotency key, and PagerDuty gets it as the `dedup_key`. Slack and Discord take no key.
- A shutdown lets a send in flight finish and record its result for ten seconds, because a result
  lost to a canceled context sends twice.
- The share is per node: with three nodes one channel is sent at most six deliveries at a time.
- A claim ranks every delivery that is due, by channel. It takes about 10 ms with 10,000 due and 85 ms
  with 100,000.
- A panic in one pass is recovered and logged; the loop continues.
- One attempt of a webhook or PagerDuty channel sends up to three times, after one and two seconds, for a transport
  error, a 429 or a 5xx. `Retry-After` lengthens such a wait to four seconds at most, because the
  delivery keeps its slot and its lease meanwhile.
- Outbound requests use the SSRF-guarded client from `httputil`, and the Slack, Discord, PagerDuty and
  webhook senders refuse redirects. Do not build a client of your own.
- A PagerDuty channel names no address: every event goes to `events.pagerduty.com`. Its routing key is in the
  request body, so the sender refuses redirects whatever client it is given, and its errors hold the status only.
- A PagerDuty alert is always a `trigger`; nothing resolves it, so the relay (`internal/events`) writes no delivery for a
  run that completed or was canceled. `pagerDutySeverity` maps the event to a severity.
- Never put a token, routing key or webhook URL in a log line.

## Testing

Unit tests with fake senders and stores cover escaping, truncation, backoff and shutdown. Crash tests
in `internal/crash/delivery_kills_test.go` kill at `NotificationAfterClaim` and
`NotificationAfterSend` and compare the receiver's ledger with the rows (EVT prefix). The claim is
modelled in [specs/rowclaim](../../specs/rowclaim/README.md) and the relay that feeds it in
[specs/outbox](../../specs/outbox/README.md).

## Changing it

A new channel type: a constant in `internal/domain`, a sender here, its registration in
`NewWorker`, the channel validation in `internal/rest`, the check on `notification_channels.channel_type`
(a migration), and the user docs. A new
retry rule changes the table in this README and the crash comparison.
