# netfault

A TCP proxy that a test puts between a client and a real server to make the server unreachable
and reachable again.

## Interface

`New(target)` listens on a loopback port. `Blackhole` keeps connections open and drops every
byte, as a network that loses packets does. `Refuse` closes every connection, as a stopped
server does. `Heal` forwards again, and `Close` stops the proxy, waits for its
goroutines and raises the panic of one.

## Invariants and gotchas

The two faults differ for a client: `Blackhole` gives no reply and no error, so only a deadline
ends the call. Test a timeout with it, and a reconnect with `Refuse`.

## Testing

Test code. The tests of packages that talk to Postgres or Redis use it.
