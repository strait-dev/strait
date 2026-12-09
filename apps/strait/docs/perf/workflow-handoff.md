# Workflow step handoff cost

A handoff is the work between one step ending and the steps behind it starting: lock the run,
record the end, count it toward the dependents, create the job runs of the ready steps, commit.

Two changes cut it, and this page records what each saved. Figures come from two places: the step
benchmarks in `internal/workflow/transition_bench_test.go` (statements, commits and round trips
counted at the pgx tracer, the dependency listener running as on a server), and the capacity
scenarios in `test/loadtest/sysbench` (areas 03-chain-50, 04-fanout-1000 and 05-dag-diamond, default
configuration, one 4 vCPU and 8 GB box shared by every process, one run each). Read the
sysbench figures as relative to each other.

## What changed

- A step that starts alone is marked running in the statement that creates its job run
  (`store.StepStartWrite`, added to the run insert through `queue.WithRunWrites`). One statement and
  one round trip less per single start.
- Step ends that queue on a run are recorded in one transaction (`handoff_group.go`). One lock, one
  read of the steps, one `ResolveStepRuns`, one batch of starts and one commit cover the group.

## Per handoff, from the step benchmarks

| Shape | Figure | Before | After |
|---|---|---:|---:|
| 200-step chain | statements per step | 7.02 | 6.03 |
| 200-step chain | round trips per step | 6.0 | 5.0 |
| 200-step chain | commits per step | 1 | 1 |
| Diamond (4 steps) | statements per step | 8.58 | 8.33 |
| Fan-out 1,000 wide, one child ends and the next starts | statements | 7.85 | 6.90 |
| Fan-out 1,000 wide, one child ends and the next starts | round trips | 6.85 | 5.90 |
| Fan-in, 50 children ending from 16 callers | statements per child | 5.04 | 0.64 |
| Fan-in, 50 children ending from 16 callers | commits per child | 1.00 | 0.12 |
| Fan-in, 50 children ending from 16 callers | round trips per child | 4.04 | 0.52 |
| Fan-in, 50 children ending from 16 callers | ms per child | 1.85 | 0.27 |

The root of a fan-out still creates its first 50 runs as 50 insert statements in one round trip
(59 statements, 9 round trips, one commit). One root end among a thousand handoffs, so it was left
alone.

## Per unit, from the sysbench scenarios

Before is v2 at bbc2a8170, after is v2 at cb11c4171.

| Area | Figure | Before | After |
|---|---|---:|---:|
| Chain of 50 steps | statements per chain | 99.0 | 87.0 |
| Chain of 50 steps | commits per chain | 22.9 | 19.9 |
| Chain of 50 steps | max sustainable load | 0 | 0 |
| Chain of 50 steps | handoff p99 at common load (ms) | 1012 | 1011 |
| Fan-out 1,000 wide | statements per fan-out | 73.8 | 58.6 |
| Fan-out 1,000 wide | commits per fan-out | 10.1 | 8.96 |
| Fan-out 1,000 wide | units per second at load 3 | 121 | 179 |
| Fan-out 1,000 wide | handoff p99 at common load (ms) | 8776 | 4697 |
| Fan-out 1,000 wide | Postgres CPU ms per unit | 16.0 | 11.7 |
| Diamond | statements per run | 125 | 117 |
| Diamond | commits per run | 30.9 | 29.4 |
| Diamond | max sustainable load (runs/s) | 25 | 25 |
| Diamond | handoff p99 at common load (ms) | 898 | 886 |

## What did not move in the first two changes

The first two changes did not move the maximum sustainable load of the chain and the diamond. Both
were held by a handoff p99 of about one second at the lowest load, which was the same before and
after and did not shrink with fewer statements, so the wait was not in the handoff transaction. The
next section names it.

## The one second wait

Cause: a missed wake. A step end commits the next step's run and its ready event, and the commit
wakes the executor. The claim that answers the wake forces a tick so the event becomes visible to
`receive`, but a forced tick is rate limited to one per 50 ms per route. A claim that came within
50 ms of the last forced tick skipped the tick, saw an empty queue, and spent the wake. The event
then waited for the next poll, `POLLER_INTERVAL`, one second. A chain hits this on almost every
step, because the step end that queues step N+1 arrives right behind the claim of step N.

Fix, in `internal/queue`:

- A claim that finds the forced tick gap not yet passed waits out the rest of it
  (`PgQueConfig.ForcedTickGap`, default 10 ms) and then ticks, instead of skipping the tick.
- A claim that returned fewer events than the receive window does not look for a second batch. The
  second batch only held events that arrived later, and each of those woke the executor itself, so
  the extra round trips only added latency.

Engine transactions also lease project rate limit tokens now (`internal/workflow/transition.go` and
`EnqueueInTx`). Every step end took one token from the project's `project_rate_limits` row, and the
row lock held until commit serialized all of a project's transactions: 57 percent of lock waits in
the diamond at 25 runs a second. A transaction now takes a lease of tokens at commit and spends it
locally.

Handoff p99 at the lowest load of each area, default configuration, one run each on the shared
4 vCPU box (ms):

| Area | Before | After |
|---|---:|---:|
| Chain of 50 steps | 1031 | 58 to 66 |
| Diamond | 842 | 67 to 103 |

Maximum sustainable load, default configuration:

| Area | Unit | Before | After | Master |
|---|---|---:|---:|---:|
| Chain of 50 steps | chains/s | 0 | 8 | 0 |
| Fan-out 1,000 wide | fan-outs started together | 4 | 4 | 2 |
| Diamond | runs/s | 25 | 25 | 50 |

The diamond is still short of master. After the changes Postgres CPU per unit (16.9 ms) is on par
with master, but at 50 runs a second the handoff p99 reads about 2.8 s with the 50 connection
pool, most of it idle in transaction. With `DB_MAX_CONNS=200` the diamond completes 184 units a
second at a load of 50 with a handoff p99 of 905 ms and 1.7 percent shed, which is just outside the
1 percent objective. Closing the rest is a pool and group commit matter, not a wake matter.

Single chain latency, measured by `TestStepHandoffLatency` in `internal/crash` against real
processes on the shared 4 vCPU box with the poll set to 30 s so only the wake can start a step:
p50 28 to 51 ms, p99 63 to 143 ms over 50 handoffs. The target of 50 ms p99 is not reliably met
there; the test bound is 250 ms p99, which the one second wait failed by a wide margin.
