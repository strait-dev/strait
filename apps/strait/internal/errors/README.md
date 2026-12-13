# errors

Error wrapping that captures a stack trace: a thin layer over `samber/oops` meant for critical paths
(worker, queue, workflow, scheduler). No package imports it yet; code wraps with
`fmt.Errorf("...: %w", err)`. Reach for it when an error crosses many frames and the stack is what an
on-call engineer will need.

## Interface

- `New(msg)`: a new error with a stack trace.
- `Wrap(err, msg)` and `Wrapf(err, format, args...)`: nil in, nil out; otherwise the error wrapped with
  context and a stack trace, still matching `errors.Is` and `errors.As` on the cause.
- `In(component)`: an `oops` builder scoped to a component for structured fields.

## Hides

The `oops` library, so callers do not import it.

## Seams

None.

## Edges

Imports `oops` only. Nothing imports it today.

## Data

None.

## How it works

1. A function that fails on a critical path wraps with `Wrap`, or with `In(component)` and the
   builder's own `Wrapf`.
2. The top of the call chain logs the error; the stack trace and fields travel with it.

## Invariants and gotchas

- Handle an error once: wrap and return, or log, never both.
- Match a cause with `errors.Is` or `errors.As`, never by the message string: wrapping adds text.
- The package name shadows the standard `errors`. Import it with an alias where both are needed.

## Testing

Unit tests check nil handling, wrapping and `errors.Is` through the wrap.

## Changing it

Changing the wrapping format changes how errors group in Sentry (`internal/telemetry`).
