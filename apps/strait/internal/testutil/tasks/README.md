# tasks

Runs the goroutines of a test on tick. A task that panics or leaves its goroutine fails the test
that started it, and not the whole test binary.

## Interface

`New(t)` returns a group without a limit, and `Limit(t, n)` one that runs at most `n` tasks at the
same time. `Go` starts a task, and `Wait` waits for every task and fails the test for each one that
panicked. A group can be used again after a `Wait`.

## Invariants and gotchas

- The code under test stops the tasks. The group never cancels them.
- A panic in a task that nobody waited for is reported when the test ends. A task that still runs
  then is left alone: a leak check finds those that must not stay.
- It imports only tick, so every package can use it without an import cycle.

## Testing

Test code. The tests of most packages use it.
