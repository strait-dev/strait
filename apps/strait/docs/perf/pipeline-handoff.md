# Pipeline step handoff cost

A handoff is the work between one step ending and the steps behind it starting: lock the run,
record the end, count it toward the dependents, create the job runs of the ready steps, commit.

Two changes cut it, and this page records what each saved. Figures come from two places: the step
benchmarks in `internal/pipelines/transition_bench_test.go` (statements, commits and round trips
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

Engine transactions also lease project rate limit tokens now (`internal/pipelines/transition.go` and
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

## Transactions held open on the step end path

The step end path was searched for every place a step end or diamond transaction stays open while Go does work that
is not a database statement. A wire level tracer (the gap between a server `ReadyForQuery` and the
client's next write, per transaction) was run against the diamond at 50 runs a second, next to
`pg_stat_activity` samples and the load diagnostic lock waits.

| Place | Hold | Verdict |
|---|---:|---|
| Idle in transaction between statements of a step end (the Go side of the transition: JSON merge, output transform, hooks, logging) | 4 to 5 percent of the transaction, about 1.4 percent in the engine alone | Real but small. Most of what `pg_stat_activity` shows as idle in transaction under saturation is client scheduling latency on the shared 4 vCPU box, not Go work |
| Wait for the project's `project_rate_limits` row lock (a bucket token taken inside the transaction by a step end, a batch enqueue or the API pipeline trigger) | statement mean 18 ms before, 99 statements left in a whole traced window after | The real hold. The row lock lasts until commit, so it serialized every transaction of the project |
| Events relay: the Redis realtime publish and the cache invalidation inside the pass transaction | 1.3 to 1.5 ms per pass, while holding the audit chain head | Left alone. Moving the publish after commit would let a crash between commit and publish lose a broadcast, which weakens at-least-once. It belongs to the relay and is flagged for the audit chain head work |
| A second pool connection taken while one is held | none found on the step end path | |
| HTTP calls inside a step end transaction | none found | |

Fix: the process leases tokens outside the transaction and spends them inside it.

- `PrepareLease` and `PgQueQueue.PrepareLeases` top up the local lease of each project before a
  transaction begins, single flight, credited whole and not at all on error. The step end
  (`StepCallback`, both the lone path and the group commit path) and the pipeline trigger
  middleware (`rlsTxMiddleware`, only for `ScopePipelinesTrigger` requests) call it before `Begin`.
- `consumeForRuns` admits the runs a transition creates together from the lease in one decision, so
  a batch enqueue takes no bucket row lock. When the lease cannot cover the batch it refuses whole
  and falls back to the bucket row, as before.
- A rollback returns the spare tokens, a commit credits them, so a failed transaction spends
  nothing it did not use.
- A group commit prepares the lease for the whole group (`PgQueQueue.PrepareLeasesFor`: 8 tokens plus
  2 for each end after the first, at most an eighth of the bucket and 128). Before this the group batch
  of 33 to 84 runs was larger than the 32 token lease, took its tokens from the bucket row inside the
  transaction and held the row until the commit: in the diamond at 50 to 75 a second 75 of 363 bucket
  statements were taken that way, and after it none.

Admission is unchanged: the bucket is still the limit and a lease only moves the spend ahead of the
transaction. No auth, RBAC or tenant boundary changed.

Group commit already covers every step end: `handoff_group.go` groups all step ends of a project, not
only fan-in, with a per caller fallback (`finishRunAlone`) so each caller gets its own error. The
fan-in test covers the shared transaction; no extension was needed.

### Measured, before and after

Base is d3110f7c1 and final is the head of this change, both built clean. Default pool, shared 4 vCPU box,
three rounds with the binary order alternated and the built in warm-up, each cell from the capacity
ladder. One round of three differs from another by more than base differs from final.

| Area | Base max load, 3 rounds | Final max load, 3 rounds |
|---|---|---|
| Diamond (runs/s) | 75, 50, 75 | 50, 50, 75 |
| Chain of 50 (chains/s) | 8, 8, 8 | 4, 8, 8 |
| Fan-out 1,000 (started together) | 4, 4, 4 | 4, 4, 4 |

Diamond at 50 runs a second, per round (base, then final):

| Figure | Base | Final |
|---|---|---|
| Handoff p99 (ms) | 181, 211, 133 | 314, 246, 127 |
| Statements per unit | 43.0, 41.1, 45.7 | 38.4, 39.1, 45.2 |
| Commits per unit | 7.5, 7.0, 9.2 | 6.6, 6.7, 8.3 |
| Postgres CPU per unit (ms) | 10.96, 10.94, 10.64 | 11.11, 11.35, 10.77 |
| Shed | 0, 0, 0 | 0.8 percent, 0, 0 |

What this shows and what it does not:

- The diamond holds 50 runs a second with shed under 1 percent on both builds in all three rounds,
  so the objective of at least 50 is met at the default pool. It was already met by d3110f7c1 in
  this measurement; the earlier "max 25" row above predates the missed wake fix.
- The lease change removes about 10 percent of the statements and commits per unit, which is what
  moving the token spend out of the transaction should do. Postgres CPU per unit did not move.
- Held load at 75 runs a second is a coin flip on both builds (base 2 of 3, final 1 of 3) and the
  diamond never held 100. A single earlier run of the final build held 75 with a handoff p99 of 171
  ms; the repeats do not support reading that as a gain. The lease change is not shown to raise the
  maximum.
- Fan-out and chain are unchanged within the spread of the box.

Reproduce: `sysbench -capacity -bin base=PATH -bin final=PATH -areas
03-chain-50,04-fanout-1000,05-dag-diamond -configs default -out DIR`, once per round.
