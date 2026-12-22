# Events and sinks

How a change in Strait reaches what reacts to it: dashboards, customer endpoints, the Record, job statistics and
ClickHouse. The details of each module are in its `README.md`. This file covers the path between them and the rules that
hold on all of it.

```text
change + event, one transaction
        |
   event_outbox
        |
   the relay (one leader) ---> live updates, cache (Redis)
        |        |        \--> analytics export (ClickHouse)
        |        \-----------> what a sink is owed (event_sink_owed), tried again later
        v
   rows of the sinks
        |
   delivery workers ---> customer endpoints
```

Two steps are apart on purpose. The relay only writes rows and never calls a customer address, so a slow endpoint cannot
hold back an event. The delivery workers call customer addresses and never read the outbox.

## The outbox

`event_outbox` holds changes that other parts of Strait react to. A row is written in the transaction that made the
change, so an event exists exactly when its change committed.

- The statements that create, move or delete a run write its event themselves, for a pipeline run too. Triggers write the
  events of pipeline steps, event waits, projects, environments, secrets, connections, members and cached tables. Go code
  with an event of its own calls `events.Publish` in its transaction.
- The created event of a run says who asked for it, with their address, in `asked`. A trigger that waits in a debounce window
  or a batch saves the same in a `job.trigger_buffered` event. Only the Record gets it: a live update is sent without it.
- The payload holds ids, states and times, and the name of a project, an environment or a secret. Inputs, outputs, errors,
  tags and secret values stay in their own tables. A sink reads what it needs when it builds its rows.
- `version` is the shape of the payload, 1 by default. Writers do not name it. Receivers get it with the event's public id
  and `seq`.
- `seq` grows with each change of one object. It is taken before the commit, so two objects can commit out of order. Compare
  it within one object only.
- The table is cut into partitions by day, on the time inside the UUIDv7 id.

## Ids in what Strait sends

The outbox, the delivery rows and the Record keep UUIDs. The sender gives each id its prefix as the last step before the
bytes leave ([`internal/publicid`](../../internal/publicid/README.md)), so a customer can use an id from a webhook in a
request. A row that waits from before an upgrade is sent in the new form too.

- Strait changes the fields it names, and nothing inside a `result`, the `data` of a log line or another value of the
  customer.
- A dedupe key, an idempotency key and the key of a signature are made from the UUID.

These stay a UUID:

| What | Why |
|---|---|
| `assignment_id` of the worker protocol, and in the `data` of a `worker_result_ignored` line | It has no prefix, and version 1 of the protocol shows it as a UUID. A worker sends it back as it got it |
| The entries the audit drain sends (`AUDIT_SIEM_ENDPOINT`) | They are entries of the Record, whose hash is made over the UUIDs |
| `X-Splunk-Request-Channel` | Splunk takes a UUID only |
| The idempotency key of an email | Only the email service sees it, and a new form would send the mail of a retry twice |
| The subject of a run token | The token is opaque to the customer, and Strait compares it with the id it keeps |
| An id that is not version 7, or is the text of another system, such as an organization of the auth provider | It has no public form |
| `project_id` in a `status_change` message on Redis | The stream of a run compares it with the project of the run before it sends the message |

## The relay

[`internal/events`](../../internal/events/README.md) reads the outbox. One process leads, in `engine` or `all` mode, and a
fence in `event_outbox_relay` keeps a replaced leader from writing. A commit wakes it, and it looks every 250 ms without a
wake.

One pass is one transaction. It reads up to `OUTBOX_RELAY_BATCH_SIZE` events, 500 by default, builds every row in memory, writes one statement for each sink, and
marks the events published. Events of one object go out in order. An event that waits for another try holds back the later
events of its own object and no others.

Each event is delivered at least once. A delivery row has a key made from the event, so a repeated pass makes no second
row.

## The sinks

A sink with rows in PostgreSQL is written in the pass. A worker then sends the rows of the first three.

| Sink | Rows | What happens next |
|---|---|---|
| `webhook deliveries` | `webhook_deliveries` | [`internal/webhook`](../../internal/webhook/README.md) signs a delivery of a subscription and posts it. 3 attempts by default (`WEBHOOK_MAX_ATTEMPTS`), 5 for an event wait, then `dead` |
| `notification deliveries` | `notification_deliveries` | [`internal/notification`](../../internal/notification/README.md) sends it to Slack, Discord, email, PagerDuty or a webhook. 5 attempts for a row of the relay and 3 for the others, then `failed` |
| `log drain feed` | `log_drain_feed` | [`internal/logdrain`](../../internal/logdrain/README.md) reads the feed from the position of each drain. A drain that accepts nothing for 7 days is stopped |
| `job stats` | `run_stats` | Health, adaptive timeouts and objectives read the totals |
| `audit` | `record_entries`, `record_heads` | The entry of the run, or of the trigger that asked for it, is in the [Record](data-and-tenancy.md#the-record) |

Three other sinks have no rows in PostgreSQL:

| Sink | When it fails |
|---|---|
| Live updates and cache invalidation, in Redis | They are not sent again. PostgreSQL has the truth, and a cache entry expires. The exception is the entry of a permission or an API key: its event is not published until Redis has taken the change |
| The audit log drain, in memory | What was queued is lost with the process. The Record still has it |
| Analytics, in ClickHouse | The event waits: see [The analytics export](#the-analytics-export) |

Every end of a job run, a cancel and an expiry too, queues a delivery to the job's own `webhook_url`. The statement that
ends the run writes that row (`runJobWebhookEffect`), not the relay, so there is one for each end and none for an end that
did not commit. The webhook secret of the project signs it (`project_webhook_secrets`). Approvals, project budgets and the cost monitor write their notification rows themselves too.

### Sent at least once

A delivery worker claims a row with a lease, sends it, and records the answer. A process that dies between the send and the
record sends again. So every receiver has to drop repeats, by `X-Strait-Dedupe-Key` for a webhook, by
`X-Strait-Delivery-ID` for a webhook channel and by `Idempotency-Key` for a log drain. A worker limits how much one receiver can
take of it: 10 requests to one webhook host, 2 sends to one channel and 1 request for each drain.

## What a sink is owed

A sink that cannot take its rows does not hold back the others. The relay writes the rows of the others, publishes the event,
and notes in `event_sink_owed`, in the same transaction, which sink missed it. The note holds ids only. Later the relay
builds the rows again, and the transaction that writes them clears the note.

- A sink is owed an event, has its rows, or was given up on. There is no other case, and no row is written twice.
- A later event of the same object waits behind an owed one, so the sink still gets them in order.
- A try counts toward the limit of 10 only when the sink took another row meanwhile. An outage therefore gives up on
  nothing, however long it lasts.
- An event that one sink refuses 10 times gets `failed_at` for that sink. The note is kept for 14 days.
- Late rows are built from the subscriptions, channels and drains of that moment. One that was added during the outage gets
  the event, and one that was removed does not.

The model is [specs/sinkowed](../../specs/sinkowed/README.md).

## The analytics export

Analytics need ClickHouse, and PostgreSQL never stands in for it. Without ClickHouse the rest of Strait works in full, and
the `/v2/analytics` routes answer `503` with `analytics_not_configured`.

The leader of the relay copies finished runs, pipeline runs, steps, event waits and approvals to
[`internal/clickhouse`](../../internal/clickhouse/README.md) every 2 seconds, apart from the passes.

1. It writes the batch down in `event_export_batch`, under the fence. The table has at most one row.
2. It sends the batch. The id of the batch is the token of each insert.
3. It marks the events exported and closes the batch, in one transaction.

When the answer is lost or the process dies, the open batch is sent again under the same token, and ClickHouse drops what it
has. So each row lands once. When ClickHouse is down, the events wait in PostgreSQL and the batch is tried again, after 60
seconds at most. The model is [specs/timeline-export](../../specs/timeline-export/README.md).

Webhook delivery rows take another way: the delivery worker puts them in a buffer in memory, and a crash can lose some.

## Retention

| What | Kept |
|---|---|
| A partition of `event_outbox` | 24 hours after its events were published. 14 days with a failed event in it. Longer while an event is still to be exported or a sink is owed one |
| `event_sink_owed` | Until the rows are written, or 14 days after the relay gave up |
| Webhook deliveries (`delivered`, `dead`) and notification deliveries (`delivered`, `failed`) | 30 days after they were made. One that is `pending` is kept |
| `log_drain_feed` | Until every drain of the project has passed the row. A drain passes rows older than 7 days when it is off, or when it works and is that far behind |
| ClickHouse | 90 days for run events, 365 days for the rest |

The retention of runs and of inbound events waits while an event older than 6 hours is still to be exported, because the
export reads parts of a run from its row. The age is counted from the moment the pass asked
([specs/retention](../../specs/retention/README.md)). A process that could not make its ClickHouse client has no exporter.
With the export configured (`events.Config.ExportConfigured`) it leaves the events it publishes for a process that can
export them.

[Retention and purge](data-and-tenancy.md#retention-and-purge) has the jobs that delete.

## The delivery pause

An operator can stop everything Strait sends to customers on its own: webhooks, notifications and log drains, of every
project. `delivery_pause` has one row while the pause holds. The `/v2/instance/deliveries` routes write it and need the internal
secret.

- `deliveries_paused()` is asked in the statement that claims the work. What waits is not claimed, so it uses no attempt.
- The relay goes on. Rows are written and wait for the end of the pause.
- A request that has left is not called back.
- For a log drain, the time of a pause is no time of failing, so a pause stops no drain.

Code that sends to customers in a new way has to ask `store.DeliveriesPaused`, or the function in its claim.

## The review of webhook URLs

A project can hold back deliveries to a URL that no admin has approved. The review is off by default. It covers
subscriptions, the `webhook_url` of a job, the `notify_url` of a wait and the `event_notify_url` of a pipeline step.

- `webhook_url_reviews` has a row for each project that has it on. `webhook_url_approvals` has the SHA-256 of each approved
  URL, because a path can hold a secret.
- A trigger on `webhook_deliveries` looks at each row that is queued. A row to a URL with no approval gets `waiting_for`
  `url_approval` and no due time, so no claim finds it and it uses no attempt.
- Turning the review on approves every URL in use. An approval makes what waits for that URL due. Turning it off makes
  everything due and forgets the approvals.
- A row and an approval that meet take the lock of the project, so no row is left behind
  ([specs/webhookreview](../../specs/webhookreview/README.md)).
- A pending row that gets another address is looked at again, as a new row is.

## Deliveries follow their subscription

A delivery of a subscription goes to the address the subscription has when it is sent, signed with its secret of that
moment. Deliveries of no subscription, the webhook of a job and the announcement of an event wait, keep their own.

- A change of address moves the pending rows that no node holds, in its transaction, after the subscription row and in
  id order, as the delete takes them. A claimed row keeps its address while its request may be in the air, and its
  outcome takes the new one if it stays pending. At most the request already under way goes to the old address.
- The worker reads the subscription once before each send. A row of a subscription that is off then ends `canceled`
  with `last_error` "the webhook subscription of the delivery is off"; one of a deleted subscription ends the same way,
  with "is deleted". Neither sends a request, uses an attempt, or counts for the breaker, the dead letters or the
  delivery analytics.
- A retry by hand and a replay take the address the subscription has now, and are refused while it is off
  (`store.ErrWebhookDeliverySubscriptionOff`) or deleted (`store.ErrWebhookDeliveryUnsubscribed`). A canceled row can
  be replayed once the subscription is on.

## Alerts

The rules are in `monitoring/prometheus-rules.yaml`. Each names its runbook.

| Alert | What is wrong | Runbook |
|---|---|---|
| `StraitEventOutboxStalled` | The oldest event was not published for over 60 seconds | [Live updates outage](../../../docs/operations/live-updates-outage.mdx) |
| `StraitEventOutboxFailed` | The relay gave up on an event, for every sink or for one | [Live updates outage](../../../docs/operations/live-updates-outage.mdx) |
| `StraitEventSinkBehind` | One sink has been owed an event for over 5 minutes | [Event sink behind](../../../docs/operations/event-sink-behind.mdx) |
| `StraitDeliveriesBehind` | A due delivery has not been sent for over 15 minutes | [Webhook delivery backlog](../../../docs/operations/webhook-delivery-backlog.mdx) |
| `StraitDeliveriesPausedLong` | Deliveries have been paused for over an hour | [Webhook delivery backlog](../../../docs/operations/webhook-delivery-backlog.mdx) |
| `StraitAnalyticsExportBehind` | The export is over 15 minutes behind | [Analytics export lag](../../../docs/operations/analytics-export-lag.mdx) |
| `StraitRetentionWaitsForExport` | The export is over 6 hours behind, so retention has stopped | [Analytics export lag](../../../docs/operations/analytics-export-lag.mdx) |

Read them from the top: an event that is not published is late everywhere, an owed sink is late in one place, and a late
delivery has its row and was not sent.

## Where a change goes

| To change | Start in |
|---|---|
| A topic, a sink or the shape of a payload | [`internal/events`](../../internal/events/README.md#changing-it) |
| How a delivery is sent, signed or tried again | the README of its worker |
| What a sink is owed, or the order of a pass | `specs/sinkowed`, `specs/outbox` |
| Who can read or write one of these tables | [Data and tenancy](data-and-tenancy.md#tables-of-events-and-deliveries) |
