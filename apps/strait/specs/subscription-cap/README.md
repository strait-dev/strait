# Subscription cap

Several requests subscribing to the event sources of one project at once, against the
`subscriptions_per_source` limit.

## Promise

An event source never holds more subscriptions than its project's limit, however many creates race.

## What each action stands for

| Action | Code |
|---|---|
| `Lock` | `usage.Service.AdmitSubscription`, through `AdmitResource`: `pg_advisory_xact_lock` on the project and `subscriptions_per_source`, in the request transaction of `rest.eventTriggersAPI.create` (POST /v2/event-triggers) |
| `Count` | the count of `event_subscriptions` of the source, a statement of its own after the lock |
| `Refuse` | the 409 of `api.usageAPIError`; `api.rlsTxMiddleware` rolls the transaction back |
| `Commit` | `api.rlsTxMiddleware` commits the insert of `store.CreateEventSubscription`, which frees the lock |
| `Abort` | any other refusal, or a crash, before the commit |

`ReleaseEarly` exists only in a broken configuration.

## Run

```sh
cd apps/strait/specs/subscription-cap
everystate SubscriptionCap.tla                                            # exit 0
everystate -config SubscriptionCapBroken.cfg SubscriptionCap.tla          # exit 12, NeverOverCap
everystate -config SubscriptionCapBrokenEarlyRelease.cfg SubscriptionCap.tla  # exit 12, NeverOverCap
```

`SubscriptionCapBroken.cfg` takes no lock: two creates read the same count.
`SubscriptionCapBrokenEarlyRelease.cfg` frees the lock before the insert is committed.

## Bounds and limits

Three creates over two sources with a cap of one. The lock is per project, so creates for
different sources of a project wait for each other. Deletes only lower a count and are left out.
