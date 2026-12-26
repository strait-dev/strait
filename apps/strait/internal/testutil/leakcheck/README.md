# leakcheck

The goroutine leak options shared by the `TestMain` of packages that start goroutines. It
imports only goleak, so any package can use it without an import cycle.

## Interface

- `Options(extra...)`: goleak options that ignore the goroutines third-party libraries keep for
  the life of the process.
- `Verify(code, extra...)`: for a `TestMain` with its own setup and cleanup; a passing run fails
  when a goroutine is still alive after cleanup.

## Invariants and gotchas

Only third-party goroutines are ignored. A goroutine of this repository that outlives a test is
a leak: stop it instead of adding an exception.

## Testing

Test code. The packages that use it are its tests.
