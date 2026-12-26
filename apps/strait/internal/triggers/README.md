# triggers

Turns an event into what it does. It owns the one way to send an event: the event is stored once, the
event triggers of its source start runs of jobs, pipelines and workflows, and the waits on its key wake.
`internal/rest` calls it for `POST /v2/events`.

## Interface

- `Service.Send(ctx, scope, *SendRequest) (*SendResult, error)`. A request has a source, a key or a key
  prefix, or a source with one of the two. The store calls an event trigger an event subscription.
- It joins the transaction of `ctx` when there is one. The caller must then commit it also when
  `SendResult.Failed` is above zero, because the event and the targets that worked are stored.
- `SendResult.Retry` asks for the same send again. Only the targets that failed are tried then.
- `SendResult.Unreached` counts the event triggers that this sender does not reach and that wait for one that does. It may
  be answered: it names nothing.
- `SendResult.Wakes` says what is stored for waits. They are woken after the commit. With `More` set, send again
  with `After` set to `Next`.
- `SendResult.Refused` is for the audit log. Do not answer it: it names targets outside the sender's
  environment.
- Errors: `*InvalidError` is a request to correct. `ErrSourceNotFound`, `ErrSourceDisabled`,
  `ErrSignatureMissing`, `ErrSignatureInvalid`, `ErrSignatureReplayed` and `ErrSignatureMisconfigured` name
  what is wrong with the source or the signature. `ErrInFlight` means the same event is being sent by another
  request, and may be sent again. The error of `Config.Admit` comes back as it is. Any other error wrote
  nothing, and the same may be sent again.
- `Starter` starts one kind of target. `Jobs` and `Pipelines` are two; a workflow is started through a
  `StarterFunc` around `workflows.Service`, whose refusals name their reason.

The caller checks the permission `events:send` and nothing else: who made an event trigger had to hold the
trigger permission of its target.

## Hides

The dedupe window, the claim of a signature, the order of the writes, and which targets a repeat tries again.

## Seams

- `Store`: `store.Queries`.
- `Starter`: jobs, pipelines and workflows, so it is a real seam.
- `Config.Match`, `Config.Signatures`, `Config.AcceptsRuns` and `Config.Admit` take functions of modules this one
  may not import.

## Edges

Imports `domain`, `runs` and `store`. Imported by `rest`.

## Data

Writes `events` and the claims in `idempotency_keys`. Runs are written by `runs`, the pipeline engine and
`workflows`.

## How it works

1. The request is checked, its source read and its signature checked. Nothing is written yet.
2. One transaction admits the event against the project's limit, claims the signature and stores the event. A
   dedupe key that names a stored event gives that event back with its outcomes.
3. Each event trigger that matches starts its run in a savepoint of its own.
4. The event gets its key, or one event is stored for each key with the prefix, with the timers that deliver them.
5. The outcomes are saved with the event.

## Invariants and gotchas

- The event, its runs, its wakes and its outcomes commit together. A crash before the commit leaves
  nothing; after it, the timer leader delivers the wakes.
- A dedupe key belongs to its source, or to the project when the event has no source, for the senders of every
  environment. The first sender that reaches a target or a wait decides for it. What nobody reached stays due in
  `events.senders`, and a later sender that reaches it starts it (`specs/redelivery`).
- A target runs with the payload of the send that starts it, also after a failure, so it never gets the payload of a
  sender that does not reach it. What a later sender has for the waits is therefore stored as an event of its own, without
  the dedupe key, and leaves out the environments whose waits were decided (`events.except_environment_ids`).
- The pages of one send by prefix share `events.send_key`, so senders with different reach share the waits between them.
- Each page of a key prefix is an event of its own under a dedupe key made of the sender's key, the prefix and the
  cursor. The cursor of the next page is saved as the target of its wait outcome, so a repeat answers the same
  page (`specs/prefix-send`). Only the first page has a source, so a series starts its runs once.
- A failed wake fails the whole send when there is no source, because the event is for nothing else.
- A sender bound to an environment starts nothing outside it, and decides nothing there either.
- A signature that was used may still do what is left of the event it was used for, and nothing else.

## Testing

Unit tests hold the request rules, signatures and page keys. Integration tests run the real store, queue, pipeline
engine and workflows service. Scenarios: REST-584, REST-585.

## Changing it

The order of claim, event, runs and wakes is in `specs/event-signature`, `specs/triggers`, `specs/redelivery` and
`specs/prefix-send`. Change them first.
