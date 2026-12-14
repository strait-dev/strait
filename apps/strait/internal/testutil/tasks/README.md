# tasks

Runs the goroutines of a test on tick. A task that panics or leaves its goroutine fails the test
that started it, by name, and not the whole test binary. It imports only tick, so any package can
use it without an import cycle.

## Interface

- `New(t)`: a group without a limit. `Limit(t, n)`: at most `n` tasks at the same time, and `Go`
  waits for a free place.
- `Go(f)`: starts `f`.
- `Wait()`: waits until every task has ended, also those that a task started, and fails the test
  for each one that panicked.

## Invariants and gotchas

The group never stops a task: the test stops the code under test, then calls `Wait`. A panic that
nobody waited for is reported at the end of the test. A task that is still running then is not
waited for; `leakcheck` reports it.

## Testing

Its own tests cover panics, tasks started by tasks, the limit and a group used again.
