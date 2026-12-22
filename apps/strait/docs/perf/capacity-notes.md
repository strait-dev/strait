## How to read this run

- Four columns, one session, one box. A is master `ac094a3c8`, B is v2 before the P3 work
  `950e5aa80`, C is v2 at the previous matrix `f35d1942b`, and D is v2 now, `731614ee2`. All four
  were built from their commits and measured back to back on the same 4 vCPU, 8 GB sandbox, with
  Postgres and Redis in Docker on the same host, the load generator and the customer endpoint on
  the same four cores. Read every figure as relative to the other columns.
- Nothing here is carried over from the earlier matrix. All four columns were rerun, so A and C
  differ from the numbers that report printed: the box state differs, the harness now warms
  every rate area before measuring, and Postgres now counts statements with
  `pg_stat_statements.track=top`, so a statement is a round trip a client sent. The earlier
  report counted the statements functions run inside a statement as well (`track=all`), which is
  why C shows 62 statements per HTTP run here and 90 there. Compare columns inside one report
  only.
- Rounds. Every cell is a fresh database and a fresh server. The ten headline areas (HTTP runs,
  worker runs at 100 and 1,000 streams, the chain of 50, fan-out, the diamond, event resume,
  webhooks, API reads) ran three rounds each, round one of every area before round two, and the
  binaries rotate their order from round to round. Schedules, the 5 level DAG, job chaining,
  both SSE areas and the tenants area ran one round each, because one full round of everything
  took 2 hours 10 minutes and the schedules area alone takes about nine minutes a cell (it waits
  for a cron minute). The whole run took 4 hours 33 minutes, over the 3 hour plan, even with the
  brief's fallback of one round for the rest. A figure is the median of the rounds with the
  lowest to the highest in brackets.
- Noisy. A column is marked noisy when its rounds disagree by more than 2x in maximum load, or by
  more than 2x and 10 ms in the p99 of the latency the area is about. 27 of the 84 measured
  columns are noisy. The ladder is coarse (a step is 1.5x to 2x apart), so
  one round landing on the next step is already a 2x. The sandbox adds to it: round one of HTTP
  runs held 150 a second for A and 200 for D and rounds two and three held 500 for both, the
  first round being the one on a cold box. Noisy cells are marked in the tables; read a verdict
  with a noisy mark as a tendency.
- A step that held every rung is a floor, not a maximum: D held the whole ladder for the chain of
  50 (8 chains a second), the fan-out (4 together), 10,000 schedules, and both SSE areas. The real
  maximum is above the top rung and the ladder needs a higher one.
- Every cell is valid: the customer endpoint never fails, and no cell had an endpoint circuit
  open.

## Did v2 get better

Yes. D against the earlier columns, from the summary table:

- D against A (master): better in 15 of 16 areas, worse in none, log drains not measured. At
  least nine are a gap of 2x or more: the chain of 50 (8 against 4), fan-out (4 against 2), the
  5 level DAG (40 against 0), the diamond (75 against 25), 10,000 schedules (10,000 against 0),
  job chaining (100 against 0), webhooks (200 against 0), API reads (800 against 0) and 10,000
  SSE streams (10,000 against 0). A zero is a master that missed the objective at its first
  rung. Worker runs are better too. HTTP runs and tenants are a tie at 500 a second, and
  D wins the tie on start p99 (40 ms against 55 ms for HTTP runs, noisy).
- D against B (the v2 before the P3 work): better in 13, worse in 2. The two are a webhook start
  p99 of 66 ms against 58 ms at the same maximum, and 1,000 SSE streams at a stream p99 of 54 ms
  against 20 ms, both one round or inside the noise.
- D against C (the previous matrix): better in 14, worse in 1. The worse one is API reads, 800 a
  second against 1,600. C held 1,600 in two of three rounds and D held 800 in all three, and the
  statement shape and cost of a read are identical in the two (below), so the difference is that
  D shed 2.1% at 1,600 where the limit is 1%. Treat it as a borderline step, not a slower read.
- The event send regression of C is gone: C resumed no wait at all (the 100 wait send timed out),
  D resumes 1,000 with a resume p99 of 609 ms where A and B take 1.2 s.

What did not move: single project HTTP runs. A holds 500 a second and D holds 500, and both shed
at 800 (A sheds 32%, D sheds 40%) because the connection pool answers 429 when it is full and the
four cores are spent (Postgres uses about 1.4 cores, the server 0.6, the rest go to the load
generator). D does it with 40% of the statements at 500 a second (10 against 26 per run), but the box is
the limit, not the code.

## How much can it handle

This is what D, the current build, held on one 4 vCPU, 8 GB box with Postgres, Redis, the load
generator and the customer endpoint all on the same four cores, with default settings. Medians of
three rounds with the range, unless it says one round. "Held" means the p99 stayed under a second,
no errors, at most 1% shed, and everything that was accepted finished. A bigger box, Postgres on
its own host, or a customer endpoint elsewhere will hold more; the ratios between the columns are
the part to trust.

- Job runs over HTTP, one project: about 500 runs a second from trigger to a finished run, with a
  start p99 of 20 to 25 ms from 100 to 500 a second (range 200 to 500 across the rounds). At 800 a
  second it sheds 40% of the triggers with a 429, and the wait for a claim rises to 230 ms. At
  500 a second that would be 43 million runs a day, but each step was held for 12 seconds, so
  this is a burst figure, not a day long one. With `DB_MAX_CONNS=200` it did not hold more (200, range 200 to 500): the box is out of CPU
  before the pool is.
- Ten projects with limits: 500 triggers a second, one round, the same as master; the step
  above (800) breaks on start p99 of 2.3 s, where the wait for a claim is 2.3 s.
- Worker mode over gRPC: 200 runs a second over 100 connected workers (range 200 to 400) and 200
  over 1,000 (range 150 to 400), twice what B held and 1.3 times C. With the pool at 200 it is
  the same, 200 over 1,000 workers.
- Pipeline chain of 50 steps: 8 chains a second held in every round, which finished about 360
  step runs a second, with a handoff between steps at a p99 of 65 ms. The ladder ends at 8, so this is a
  floor. Master holds 4.
- Fan-out 1,000 wide: 4 fan-outs started together, 4,000 step runs, finish inside the 30 second
  budget in every round at 484 runs a second. This is a floor too.
- Pipeline DAG with 5 levels and fan-in: 40 pipeline runs a second, one round, which is 435 step
  runs a second. At 80 it errors (2.5%).
- Pipeline diamond: 75 pipeline runs a second (range 50 to 100), which is 296 step runs a second,
  with a handoff p99 of 61 ms at the common load and 210 ms at 75 a second. At 100 it sheds 2.6%.
- 10,000 schedules due at once: all 10,000 start within the budget at 439 runs a second, one
  round. This is a floor.
- One event resuming waiting runs: 1,000 waiting runs resumed by one event with a resume p99 of
  609 ms. 2,000 waiting runs do not all finish within 30 seconds (1,000 of 2,000 were left, the
  same as A and B).
- Job chaining, a finished job triggering the next: 100 chains a second, one round, with a
  handoff p99 of 125 ms at the common load. B and C held 200 with the larger pool where D held
  100 (D shed 1.7% at 150), one round each, so rerun it before drawing a conclusion.
- Webhook deliveries, from the customer's answer to the first attempt: 200 triggers a second (range
  150 to 300), the same as B and C. The step above sheds 1.6%.
- API reads, a mix of run list, run detail and dashboard: 800 reads a second in all three rounds
  at a p99 of 13 ms. At 1,600 it sheds 2.1%. Master sheds 72% of the reads at 100 a second.
- Live updates: 1,000 SSE streams open together with a p99 of 54 ms from a run ending to the
  event, and 10,000 open together with a p99 of 230 ms (A leaves 31 of 10,000 without the event).

## Next improvements, ranked

The ranking is by what stands between D and a higher maximum on this box, with the evidence
from this run. The diagnostics (wait events, lock waits, the statement table) are from a separate
pass of the harness with `LOADDIAG_DIR` set, one round per area on D (HTTP runs and API reads
also on master, API reads also on C), sampling the busiest step that held. The raw files stay on
the box; the figures that matter are quoted here.

1. The fixed cost under light load: attributed and mostly removed; the long tail is open. At 50
   runs a second v2 took 31 statements and 34 commits per HTTP run where master took 31 and 12.
   The attribution pass (`z-idle` at no load and `a-http-fast-50`, with `SYSBENCH_PG_LOG_DIR` and
   `ledger/txsources.py`, which groups the Postgres log into transactions by source) found:

   | Source | Idle commits/s | At 50 runs/s | What it was |
   |---|---|---|---|
   | `NOTIFY` fan-out | 0 | about 1,000 of 1,669 | Not a statement in the log. A notification wakes every listening backend of the database, whatever its channel, and each woken backend commits a transaction. About 6 sessions listen, so each `NOTIFY` cost 1 + 5 commits. Two senders: the Waker (136 notifications a second at 50 runs a second, one per commit burst) and the PgQue ticker (one per forced tick, on a channel nobody listens to) |
   | `pgque.ticker()` in `RunTicker` | 10.0 | 4.5 | The ticker ran every 50 ms whether or not it could tick |
   | Claim path | 0.5 | about 60 (force tick, receive, lag read and ack each their own transaction) | A claim that finds nothing paid a transaction for the receive and one for the lag read |
   | Outbox relay | 2.0 to 3.9 | 9 | A pass every 250 ms when idle (one transaction of five statements), and a ping after every quiet wait |
   | Leader lock lock/unlock pairs | 2.6 | n/a | One pair per `RunWithAdvisoryLock` loop iteration, about 1 a second for each leader loop |
   | About 20 pollers at 0.5 to 3 a second | about 17 | n/a | Schedule poller (1.5, 3 statements), timers, webhook claim (1.0), log drain (0.5), debounce and batch (0.5 each), outbox claim (0.5), retry (0.5), audit dead letters |

   What changed, each with its test: the vendored PgQue baseline (`000001`) takes the notification out of the PgQue
   ticker (a forced tick makes a tick and wakes nobody); the Waker pause doubles from 5 ms to 40 ms
   while commits keep arriving and resets after a quiet spell; `RunTicker` backs off from 50 ms to
   `QUEUE_PGQUE_TICK_IDLE_INTERVAL` (1 s) while its runs make no tick; a claim that finds nothing
   sends its receive and its lag read as one batch; the relay pings after `PingInterval` of quiet
   and not after every wait. Three rounds on the same 4 vCPU box, median of three:

   | Rate | Binary | Commits/run | Statements/run | Commits/s | Postgres CPU (% of a core) | Start p99 (ms) |
   |---|---|---|---|---|---|---|
   | 0 | before | n/a | n/a | 62 | n/a | n/a |
   | 0 | after | n/a | n/a | 32 | n/a | n/a |
   | 0 | master | n/a | n/a | 50 | n/a | n/a |
   | 50 | before | 33.4 | 31.0 | 1,666 | 60 | 44.5 |
   | 50 | after | 12.2 | 28.1 | 604 | 57 | 42.8 |
   | 50 | master | 11.8 | 30.8 | 590 | 30 | 64.2 |
   | 100 | before | 22.9 | 22.1 | 2,275 | 110 | 21.7 |
   | 100 | after | 9.0 | 20.7 | 892 | 96 | 25.1 |
   | 100 | master | 9.6 | 28.5 | 953 | 47 | 62.4 |
   | 500 | before | 4.8 | 8.5 | 2,215 | 270 | overloaded |
   | 500 | after | 3.1 | 8.2 | 1,395 | 265 | overloaded |
   | 500 | master | 6.5 | 23.3 | 3,168 | 166 | 291 |

   Commits per run at 50 fell from 33 to 12.2, level with master's 11.8, and the commits per
   second from 1,666 to 604. Idle fell from 62 to 32 a second, which is not near zero: what is left
   is the table above, a long tail of loops that each commit about once a second for a latency
   reason of their own, and each needs its own wake signal or backoff. Postgres CPU did not follow
   the commits (57% of a core against 60% at 50 runs a second): the commits that went were
   cheap ones, and the CPU is in the statements, 28 a run against master's 31 but heavier ones
   (`INSERT INTO runs`, `run_timeline_counts`, see item 2). At 500 runs a second the box is past
   its maximum for both v2 builds (the start p99 is the backlog, 0.2 to 16 s); completed runs a
   second did not fall (470 against 454). The chain's handoff p99 is unchanged (990 against 995
   ms), and the start p99 at 100 runs a second is within noise (25.1 against 21.7).

   Not done, and why. The drain poll: with no worker queues connected, `dequeueRuns` asks for as
   many runs as the HTTP pass returned, so a poll that claims anything leaves a backlog hint and
   every completion polls again past the wake gap, about 60 polls a second at 50 runs a second
   against the 25 the gap allows. Asking for the full capacity instead removes them and cut the
   commits at 100 runs a second from 9.0 to 6.0 a run, but it doubled the start p99 there (25 to
   50 ms), so it was not taken. The relay's idle poll could move from 250 ms to 500 ms for 2
   commits a second less and still hold the one second bar when a wake is lost. Listener
   multiplexing (one session for the five `LISTEN` sessions) is the large change that would cut
   the `NOTIFY` fan-out itself.
2. The two largest statements of every area are the same two. `INSERT INTO runs` costs 0.4 to 2.1
   ms of Postgres time per run and `INSERT INTO run_timeline_counts` 0.7 to 2.4 ms per run, with
   0.26 to 0.65 calls per run. In HTTP runs they are 3.4 ms of the 4.6 ms a run costs in the
   statement table, in the chain of 50 the second one alone is the largest line at 2.37 ms per
   run, in job chaining they are first and second, in webhooks second and first, and in fan-out
   first and third. CPU, not waiting, is where the time goes: 51% of the busy readings in HTTP
   runs, 75% in the chain, 86% in fan-out and 88% in event resume are on CPU with no wait event,
   and lock waits are under 1% of them except the diamond (10.7%) and job chaining (2%). Look
   first at what makes the insert into `runs` cost 2 ms (the `moved` CTE, the project check with
   `FOR KEY SHARE`, the indexes) and at whether the timeline counters can be written once per
   batch instead of per run.
3. `project_rate_limits` is the one hot row. In the diamond 10.7% of the busy readings are lock
   waits (6.1% `Lock:transactionid`, 4.6% `Lock:tuple`), and the waiting statement in each of
   the top five lock lines is the `INSERT INTO project_rate_limits ... ON CONFLICT` of one
   project: 186 readings behind another insert of the same row, 55 and 12 behind the insert into
   `runs`, 26 and 14 behind other sessions. The statement costs 2.28 ms per run at 0.27 calls per
   run, the largest in that area. The diamond breaks at 100 runs a second with 2.6% shed and a
   handoff p99 of 805 ms. Master has the same row: its HTTP runs show 31 readings on it. Perf 3
   added rate-limit leases and the row is still one per project, so a pipeline that creates a
   step run per node still updates it per node.
4. The wait for a claim. At saturation the start latency is the queue wait: at 800 HTTP runs a
   second the p99 start is 231 ms and 227 of it is queued to claimed (trigger to queued 7 ms,
   claimed to endpoint 9 ms); in the tenants area at 200 a second the p99 start is 391 ms and 372
   is the claim wait, and at 800 it is 2.3 s. Below saturation the stages are small (HTTP at 100 a
   second: 2 ms, 15 ms, 5 ms), and the median claim wait is half of B's (12 ms against 24
   ms at 50 a second), which fits the adaptive wake gap. The tail is what remains.
5. Where the pool sheds. Every area that breaks above 500 a second breaks by a 429 (HTTP at 800:
   40%, the diamond at 100: 2.6%, webhooks at 300: 1.6%, API reads at 1,600: 2.1%, job chaining at
   150 with the larger pool: 1.7%). Peak connections at the break are 41 to 52 on the default
   pool. The 200 connection rows hold the same loads or less on this box, so the cause is the
   four cores, but a bigger box will meet the admission limit first, so check that the 1% shed
   line and the pool size agree before you give D more cores.
6. The ladders. D held every step for the chain of 50, fan-out, 10,000 schedules and both SSE
   areas, so those maxima are unknown above the top rung (8, 4, 10,000, 1,000 and 10,000). Add
   rungs before the next matrix, and add a rung between 500 and 800 for HTTP runs, which is where
   the box saturates, and between 1,000 and 2,000 for event resume, which is where D stops.
7. Event resume above 1,000 waiting runs. 2,000 does not finish in 30 s on D, A or B (1,000 of
   2,000 unfinished). D spends 10 statements and 2.9 commits per resumed wait against 37 and 8.8
   for master, so the cost is no longer the writes; the diagnostics show 88% of the busy
   readings on CPU and 0.36 `pg_locks` reads per wait costing 0.21 ms.
8. Webhook deliveries cost more than they should: 51 statements and 38 ms of Postgres CPU per
   delivery at the common load against 37 and 18 on master, with `INSERT INTO webhook_deliveries`
   (0.84 ms per run) and `UPDATE webhook_deliveries` (0.46 ms, 0.45 calls) the third and fourth
   lines. The maximum is the same as B and C because the box saturates first, but the cost per
   delivery is 2x master.

## Cheaper hot writes (items 2 and 3 above)

Measured on the default 4 vCPU sandbox with `sysbench -capacity`, binaries `before` (head before
this work) and `after`, interleaved, three rounds each, default configuration. A figure is the median
of the three rounds at a load every cell ran. The box has 2x to 3x timing noise from round to round, so
read the cost columns (statements, commits, Postgres CPU per unit) before the latencies, and a maximum
load is good to one step only.

### Causes found

- **`INSERT INTO runs` and the move statements carry CTEs that cannot write.** Every data-modifying CTE
  costs its statement the executor setup of its table (the ModifyTable node, the relation and its
  indexes) and fires that table's statement triggers whether or not it writes a row. A claim carried the
  child end, slot release, attempt close, wait close, chain and step advance effects of a general move,
  which a move from queued into running cannot have; a batch of moves carried the delivery, circuit and
  cost writes whether or not a move had them; the run insert carried the slot, attempt and child count
  of runs that are created queued and have no parent. The `FOR KEY SHARE` project check, the planner and
  any single index were measured and are not the cost: an uncontended insert is 0.5 to 0.9 ms, and the 2
  to 6 ms in the statement tables is CPU saturation spread over many small per node costs. No index on
  `runs`, `run_attempts`, `run_timeline_counts` or `run_events` was dropped: each has a reader (checked
  against `pg_stat_user_indexes` and the code). `run_events_pkey` could merge into the type index, and the
  `record_entries` indexes with no scan in these runs are candidates, but the second is the Record's
  and neither was changed.
- **The timeline counter stays per statement.** `run_timeline_counts` carries the exact 10,000 event cap
  between moves and logged events through one row (`docs/architecture/run-lifecycle.md`). Writing it on
  `runs` instead would save about 7 percent of a move and give the cap two writers, so it was not done.
- **The rate limit row was taken inside the transaction by the group batch, not by the lease.** A
  diagnostic build counted every statement on the bucket in a diamond run at 50 to 75 a second: 288 of the
  363 were lease top-ups before a transaction (one statement, no transaction held), but 54 were batches of
  33 to 84 tokens and 21 were lease refills taken on the transaction itself. The handoff group enqueues
  the runs that follow all of its ends in one batch, a batch is admitted from the lease only when the
  lease holds all of it, and the lease was prepared at 8 tokens, so the batch took its tokens from the
  row and held the row until the commit. After the change none of the 345 statements is on a transaction.

### Fixes

| Fix | Commit |
|---|---|
| Run insert in 16 shapes (key, spawn, running, link), claim effects limited to a move into running, move batch in 16 shapes (deliveries, circuits, costs, into running), parameters only a shape names are last | `cee2d405a` |
| `PrepareLeasesFor`: the lease is prepared for the whole group of step ends (8 plus 2 per end after the first), the shortfall in one statement of at least a lease, bounded by an eighth of the bucket and 128 tokens | `151a6a9c9` |

The limit stays exact: a lease is tokens already taken from the bucket row, so what a process spends is
never more than the bucket kept and a rollback loses tokens at worst.
`TestIntegration_DUR321_ConcurrentAdmissionNeverPassesTheBucket` drives 16 workers (prepared leases,
request style transactions that commit, roll back and enqueue batches) against a bucket of 100 with no
refill: with commits only, exactly 100 runs exist; with rollbacks and batches, at most 100. It fails
(190 runs) when a lease is credited twice what it took.

### Before and after

HTTP runs, the diamond DAG and fan-out are from one interleaved run of both binaries. The chain of 50 is
from a second interleaved run that also held a binary with the first commit only (`c1`), after the first
run showed `after` 13 percent slower at saturation in all three rounds and the second showed it faster in
all three. No code path explains the first, so it is read as drift of the box, and the second is the
figure given.

| Area | Max load before / after (per round) | Cost per unit at a shared load: statements, commits, Postgres CPU ms, before to after | Start or handoff p99 before to after |
|---|---|---|---|
| HTTP runs | 400, 200, 200 / 400, 200, 200 triggers/s | at 50/s 96.1 to 90.5, 34.3 to 34.4, 21.5 to 20.8; at 100/s 67.1 to 64.4, 20.1 to 20.9, 18.5 to 16.3; at 200/s 36.0 to 34.9, 8.1 to 7.8, 12.2 to 12.1 | start 53 to 52 ms (50/s), 62 to 41 (100/s), 99 to 59 (200/s) |
| Diamond DAG | 50, 75, 75 / 75, 75, 75 runs/s | at 5/s 138.9 to 135.4, 41.0 to 40.4, 45.9 to 42.4; at 25/s 71.0 to 70.3, 18.2 to 18.9, 17.9 to 17.0; at 75/s 33.1 to 36.2, 5.4 to 6.1, 8.9 to 8.2 | handoff 496 to 175 ms at 75/s (held in 2 of 3 rounds before, 3 of 3 after) |
| Chain of 50 | 8, 8, 8 / 8, 8, 8 chains/s | at 8/s 26.5 to 25.3, 6.8 to 6.6, 8.1 to 7.1 (units 302 to 326 a second, drain 6.6 to 4.6 s) | total p99 9.7 to 6.9 s, start p99 374 to 169 ms (before: two rounds, the second broke at 4 chains/s) |
| Fan-out 1,000 | 4, 4, 4 / 4, 4, 4 started together | at 1 started 23.6 to 23.3 statements, 3.3 to 2.9 commits, Postgres CPU 8.3 to 7.8 | handoff p99 unchanged (14.4 s at 4) |

The gain is modest, which is what the cost split above predicts: slim statements cut 2 to 8 percent of
the Postgres CPU of a unit at light load and almost nothing at the top, where the box is full of the work
every unit still does. The diamond statement table shows it where it concentrates: statements per run
32.7 to 28.4, and `INSERT INTO run_timeline_counts` (the move batch and the claim) 5.8 to 3.2 ms per run
and `INSERT INTO runs` 2.0 to 1.8 ms per run, measured on the diagnostic pass at the busiest held step
(50 a second before, 75 after, so the after figure is at the higher load). The maximum load of the HTTP
runs, chain and fan-out did not move: one step is a factor of 1.5 to 2 and the box saturates in the same
step. The diamond reaches 75 a second in every round instead of two of three, and its diagnostic pass
shows no lock wait on `project_rate_limits` after the change (before: 3 of 17 lock readings in this
pass, and 10.7 percent of the busy readings in the earlier one).

### What is still hot

- `record_heads` (the Record's signing chain, one row per project) is now the first lock wait of the
  diamond: 12 of the 15 lock readings after the change (11 of 17 before), behind the `commit` and the `record_entries`
  insert of another transaction. It is the same shape as the rate limit row and is the next place to
  look; it was left alone because the chain is the audit trail's integrity.
- The harness leaves the default project limit (1,000 burst, 500 a second refill), so HTTP runs above 500
  a second may be bucket-bound, not CPU-bound, in these cells.

## Trigger group commit and the sizes of the request pools

Measured on the default 4 vCPU sandbox with the `g-paths` scenarios of `sysbench`: single triggers, run
reads, run lists and the SDK calls of the runs (heartbeat, checkpoint, complete) at once, for one
project. Five paired rounds, binaries in turn, fsync on (about 0.1 ms each on this disk), with no added
delay and with 3 ms to PostgreSQL. A figure is the median of the rounds. Nothing was measured at 16 vCPU.

### Grouping single triggers does not pay

`single` is the code today. `group` collects the triggers of a project for 2 ms, at most 64, and commits
them in one transaction before it answers any. `no request tx` has no grouping: the trigger is one
statement that commits by itself.

| Delay, triggers/s | Trigger p50 ms: single / group / no request tx | Trigger p99 ms | Commits per run | Statements per run |
|---|---|---|---|---|
| 0 ms, 50 | 1.53 / 3.74 / 1.39 | 3.6 / 5.7 / 3.1 | 21.3 / 21.4 / 21.2 | 46.8 / 46.9 / 46.8 |
| 0 ms, 100 | 1.51 / 3.75 / 1.43 | 4.4 / 7.3 / 3.8 | 16.3 / 16.3 / 16.4 | 35.4 / 35.4 / 35.4 |
| 0 ms, 300 | 1.59 / 3.82 / 1.52 | 8.1 / 10.6 / 7.0 | 10.6 / 10.6 / 10.6 | 23.1 / 23.1 / 23.1 |
| 0 ms, 500 | 2.48 / 4.97 / 2.13 | 14.4 / 17.7 / 22.6 | 9.1 / 8.7 / 9.1 | 20.0 / 20.8 / 20.0 |
| 3 ms, 50 | 7.96 / 7.28 / 4.73 | 13.0 / 11.1 / 8.4 | 19.4 / 19.5 / 19.4 | 41.1 / 41.1 / 41.0 |
| 3 ms, 100 | 7.62 / 6.90 / 4.43 | 11.8 / 10.2 / 8.4 | 15.0 / 15.2 / 15.2 | 31.3 / 31.3 / 31.4 |
| 3 ms, 300 | 8.11 / 7.09 / 4.72 | 13.7 / 24.9 / 9.5 | 9.6 / 9.6 / 9.6 | 20.8 / 20.9 / 20.8 |
| 3 ms, 500 | 9.22 / 21.23 / 5.41 | 18.3 / 36.2 / 14.2 | 8.0 / 7.7 / 8.1 | 17.4 / 18.3 / 17.8 |

A trigger is one of the 8 to 21 commits of a run, and at these rates 2 ms rarely holds two triggers of a
project, so a group saves at most 5 percent of the commits and every trigger pays the wait. What helps
with a distant database is the round trip, not the commit: a trigger without a request transaction makes
one instead of two. It was not built either, because a trigger that fails after its insert would then
leave a run behind.

### The API pool needs about as many connections as the trigger pool

`all` mode, `DB_MAX_CONNS=50`, 3 ms to PostgreSQL. The columns are trigger / API connections; `shared` is
one pool of 22 for both. Refusals are 429 answers a round, of 3,000 heartbeats and 9,000 triggers at 300
a second and 5,000 and 15,000 at 500.

| Triggers/s | | shared | 18 / 5 | 14 / 9 | 11 / 12 |
|---|---|---|---|---|---|
| 300 | heartbeats refused | 0 | 1,099 | 0 | 0 |
| 300 | run read p50, p99 ms | 4.6, 8.9 | 23.4, 78.9 | 4.3, 38.1 | 4.4, 8.2 |
| 300 | triggers refused | 6 | 0 | 0 | 18 |
| 500 | heartbeats refused | 14 | 3,223 | 1,642 | 719 |
| 500 | run read p50, p99 ms | 6.1, 30.5 | 25.2, 80.3 | 15.3, 76.5 | 6.1, 18.3 |
| 500 | triggers refused | 85 | 41 | 90 | 71 |

A second run of five rounds compared 11 / 12 with smaller trigger pools: at 300 a second 9 / 14 refused
282 triggers and 8 / 15 refused 151, where 11 / 12 refused 17 and the shared pool 7. With no delay 11 / 12
is level with the shared pool or better at 300, 500 and 800 a second. One path stays worse than the
shared pool: SDK calls at 500 a second with 3 ms, where the runs need more than 12 connections (719
heartbeats refused against 14 in the first run, 698 against 551 in the second). Such a node needs a
larger `DB_MAX_CONNS`.

In `api` mode, with an `engine` process on the same box, 20 / 19 was level with one pool of 35 at 300 and
500 a second with and without the delay, and refused fewer triggers (43 against 144 at 500 with 3 ms).
27 / 12 refused 811 heartbeats there, and 24 / 15 made run reads slower in four rounds of five.

### Measure on analyzed tables

On an empty table Postgres plans to read all of it, and a prepared statement keeps that plan until the
table is analyzed. SDK completions then read thousands of buffers each and a round cost 1.7 times the
Postgres CPU of the next. The scenarios now fill and analyze the tables before they measure. The dispatch
pool is safe from this (`enable_seqscan=off`), the API and trigger pools are not.

## Split processes, ticks, pools and a long run

Measured on commit `7a73570ca` for ticket P4-20, on default sandboxes of 4 vCPU and 8 GB. Nothing was
measured at 16 vCPU. Unless a line says otherwise the server, Postgres and Redis had one sandbox and the
load generator and the customer endpoint another on the same host, 0.5 to 0.8 ms away over a private link
(`-server-host`). Postgres ran with fsync off. Rounds are paired: the shapes or settings took turns, and a
figure is the median with the range in brackets where it matters.

Two things about the boxes decided numbers before the server did, so check them first:

- **The disk.** With fsync on, 1 in 100 flushes took 16 ms or more and the worst 104 ms. In worker mode
  the claim wait p99 was then 0.3 to 2.2 s, `e1` and `e2` missed 600 runs a second and no shape held 800.
  With fsync off every shape held 800.
- **The neighbours.** One sandbox lost 25 to 45% of its CPU to its host for half an hour. It held 100
  worker runs a second where another held 800. A capacity step now records `box_stolen_pct`, and a
  cell whose step broke while the host took more than 5% is invalid.

### Shapes

`e1`, `e2` and `e3` are `api=1,engine=1..3,gateway=1`; `all` is one process. HTTP runs, three rounds of 24
seconds. Server and Postgres CPU are ms per run.

| Runs/s | Shape | Claim wait p50, p99 ms | Start p99 ms | Triggers refused | Statements / commits per run | Server / Postgres CPU ms | Box busy |
|---|---|---|---|---|---|---|---|
| 300 | all | 7.1, 13 | 17 (16 to 20) | 0 | 8.2 / 4.0 | 1.27 / 2.5 | 30% |
| 300 | e1 | 7.1, 13 | 16 (16 to 19) | 0 | 8.4 / 4.2 | 1.46 / 2.4 | 30% |
| 300 | e2 | 4.8, 13 | 20 (20 to 21) | 0 | 11.2 / 6.1 | 1.76 / 3.7 | 42% |
| 300 | e3 | 5.3, 17 | 31 (23 to 48) | 0 | 13.6 / 7.6 | 1.94 / 4.7 | 52% |
| 600 | all | 7.1, 14 | 20 (19 to 29) | 0 | 5.2 / 2.5 | 1.03 / 1.6 | 42% |
| 600 | e1 | 7.2, 16 | 23 (21 to 37) | 0 | 5.3 / 2.6 | 1.04 / 1.7 | 42% |
| 600 | e2 | 5.4, 31 | 46 (42 to 64) | 0 | 7.0 / 3.9 | 1.32 / 2.6 | 61% |
| 600 | e3 | 7.0, 86 | 118 (117 to 149) | 0 | 8.3 / 4.6 | 1.37 / 3.1 | 69% |
| 800 | all | 7.5, 24 | 31 (30 to 74) | 0 | 4.4 / 2.2 | 0.94 / 1.4 | 50% |
| 800 | e1 | 7.5, 47 | 54 (34 to 178) | 0 | 4.5 / 2.2 | 1.00 / 1.4 | 52% |
| 800 | e2 | 6.4, 115 | 150 (129 to 191) | 0 | 5.8 / 3.2 | 1.15 / 2.1 | 70% |
| 800 | e3 | 9.5, 231 | 288 (158 to 302) | 0.06% | 6.6 / 3.7 | 1.14 / 2.6 | 78% |
| 1,200 | all | 8.5, 54 | 64 (49 to 82) | 0.03% | 3.9 / 2.0 | 0.83 / 1.4 | 68% |
| 1,200 | e1 | 10, 151 | 164 (97 to 201) | 0.15% | 4.0 / 2.0 | 0.93 / 1.5 | 74% |
| 1,200 | e2 | 13, 250 | 274 (167 to 333) | 0.17% | 4.6 / 2.4 | 0.95 / 1.8 | 86% |
| 1,200 | e3 | 24, 354 | 391 (376 to 675) | 0.40% | 4.7 / 2.5 | 0.97 / 1.9 | 89% |

Worker runs over 100 streams, four rounds of 18 seconds:

| Runs/s | Shape | Claim wait p50, p99 ms | Start p99 ms | Statements / commits per run | Server / Postgres CPU ms | Box busy |
|---|---|---|---|---|---|---|
| 300 | all | 21, 41 | 45 (45 to 46) | 12.9 / 4.4 | 1.20 / 2.05 | 25% |
| 300 | e1 | 22, 42 | 48 (48 to 49) | 14.7 / 6.3 | 1.57 / 2.46 | 31% |
| 300 | e2 | 15, 40 | 47 (46 to 71) | 16.7 / 7.9 | 1.83 / 3.37 | 40% |
| 300 | e3 | 12, 37 | 46 (45 to 48) | 18.6 / 9.6 | 2.04 / 3.89 | 46% |
| 600 | all | 19, 42 | 48 (47 to 115) | 11.4 / 3.9 | 1.14 / 2.01 | 49% |
| 600 | e1 | 21, 95 | 105 (55 to 134) | 13.0 / 5.6 | 1.30 / 2.13 | 53% |
| 600 | e2 | 17, 157 | 178 (49 to 279) | 13.5 / 6.0 | 1.46 / 2.89 | 67% |
| 600 | e3 | 14, 139 | 179 (104 to 623) | 14.4 / 6.7 | 1.55 / 3.22 | 74% |
| 800 | all | 31, 78 | 83 (57 to 127) | 11.3 / 4.0 | 1.12 / 1.91 | 63% |
| 800 | e1 | 29, 173 | 181 (57 to 425) | 12.3 / 5.1 | 1.21 / 1.89 | 64% |
| 800 | e2 | 22, 250 | 280 (85 to 840) | 12.5 / 5.3 | 1.34 / 2.41 | 77% |
| 800 | e3 | 23, 286 | 324 (176 to 430) | 13.2 / 5.8 | 1.37 / 2.70 | 84% |

What follows from it (ADR 0011 of the v2 plan holds the decisions):

- One `engine` beside an `api` and a `gateway` costs what `all` costs for HTTP runs. In worker mode it
  costs about 1.6 statements and 1.5 commits more a run, because the task reaches the gateway through a
  row and a `NOTIFY` and not through memory.
- Each further engine makes the batches smaller (6.2 events at 600 a second with one, 3.8 with two, 2.9
  with three) and so adds statements, commits and Postgres CPU to every run. On one box that lengthens the
  p99. The engines do not wait for each other: the median claim wait falls with two.
- An engine used 47% of one core at 1,200 runs a second, the `api` process 63%. Add an engine for
  failover, and beyond two only for CPU.
- `all` sends its worker tasks through the same rows as the split. That costs it 2.2 statements and 0.57 ms
  of Postgres CPU a run: the insert, shared by a batch, and one update each for the result and the end. The
  split adds 0.4 statements, the claim by the gateway.
- With no load `all` commits 33 times a second, `e1` 46 and `e3` 96. At 50 runs a second a run costs 11.4,
  12.5 and 18.6 commits. In `e3` the extra ones at rest are attempts at leader locks another engine
  holds (about 28 of 114 transactions a second) and the pollers every engine runs (webhook claims, log
  drains, debounces, batches, timers). At 50 runs a second they are forced ticks, empty receives and
  `NOTIFY`.

### Capacity of one process, with higher ladders

The matrix of this file again, on `7a73570ca` with the same shape: one process, one box for the server,
Postgres, Redis and the load, default settings, fsync off. The top rungs went up, and the project limit of
500 runs a second is lifted, because most areas of column D had reached their last rung or that limit. "Then"
is column D, which was recorded and not run again. Figures other than the maximum are at the load D held,
and they are the medians of the new rounds against the one cell of D that `capacity.json` keeps.

| Area | Then | Now, each round | What breaks first | p99 ms then, now | Commits per unit then, now | Postgres CPU ms per unit then, now |
|---|---|---|---|---|---|---|
| HTTP runs a second | 500 | 800, 1,600, 800 | triggers refused at 1,200: 10%, 1.5% | start 19, 18 | 6.9, 2.8 | 2.6, 1.9 |
| Worker runs a second, 100 streams | 200 | 600, 1,200, 800 | triggers refused at 800 and 1,200 | start 121, 46 | 9.4, 4.9 | 9.5, 2.8 |
| Worker runs a second, 1,000 streams | 200 | 800, 800, 1,200 | refused 6.5%, start p99 1.04 s at 1,200 | start 204, 47 | 10, 5.5 | 10, 2.9 |
| Ten tenants, runs a second | 500 | 800, 800, 800 | start p99 5 to 9 s at 1,200 | start 211, 21 | 6.3, 2.9 | 3.2, 2.2 |
| Chains of 50 steps started a second | 8 | 16, 32, 32 | handoff p99 1.5 s at 24; 32 is the last rung, 800 to 870 steps a second | handoff 190, 71 | 6.2, 3.8 | 6.0, 3.7 |
| Fan-outs 1,000 wide at once | 4 | 8, 8 | starts refused at 12 | | 3.2, 3.3 | 4.7, 2.7 |
| DAG of 5 levels, a second | 40 | 80, 80 | handoff p99 2 to 4 s at 120 | handoff 303, 120 | 6.2, 3.7 | 5.2, 2.8 |
| Diamond, a second | 75 | 200, 200, 100 | handoff p99 over 1 s at 200 or 300 | handoff 208, 39 | 6.1, 5.0 | 7.9, 4.7 |
| Schedules due at once | 10,000 | 50,000 | not found: 18 s of the 30 s allowed | start 23,233, 3,529 | 7.2, 3.6 | 5.0, 0.5 |
| Waits resumed by one event | 1,000 | 24,000, 8,000 | 1 error in 12,000 in one round; the last rung in the other | resume 3,572, 797 | 4.3, 1.0 | 7.2, 1.5 |
| Job chains a second | 100 | 600, 800, 300 | start p99 over 1 s at 400 to 800 | start 168, 17 | 12, 8.1 | 13, 4.1 |
| Runs with a webhook a second | 200 | 600, 600 | delivery p99 3 s at 800 | delivery 100, 145 | 12, 6.4 | 8.4, 5.6 |
| API reads a second | 800 | 800, 1,600 | reads refused 8% at the next rung | read 6, 14 (5 to 20) | 1.6, 1.5 | 1.0, 1.4 |
| SSE streams, 1,000 area | 1,000 | 8,000, 8,000 | not found | stream 54, 40 | 5.1, 3.7 | 2.3, 1.3 |
| SSE streams, 10,000 area | 10,000 | 25,000, 25,000 | not found: p99 0.6 to 1.0 s at the last rung | stream 230, 158 | 2.4, 2.2 | 0.9, 0.1 |

- Every area holds more than it did, 1.6 to 8 times as much; API reads hold the same or twice. No commit or
  Postgres figure is clearly worse. The two latencies that are higher are the webhook delivery (100 to 145 ms)
  and the API read, whose first round ran while the box was busier and whose second gave 5 ms.
- Pipeline steps make 10 to 60% more statements than they did (fan-out 5.9 to 9.4, chain 9.9 to 11, diamond 15
  to 18) for less Postgres CPU. It was not looked into.
- One rung is 1.3 to 2 times the one below, and the rounds of one area differ by up to one or two rungs, so a
  maximum is a range. The box runs the load too: with the generator on a box of its own the same process held
  1,200 HTTP runs a second in every round.
- The start at 100 slots made no difference here, in one paired round of seven areas (HTTP 1,200 against
  800, job chains 600 against 300, 1,000 streams 800 against 1,200, the rest the same or one rung). A ladder
  climbs slowly enough for the limit to grow with it.
- Log drains were not measured: a drain refuses a receiver on the box of the server.

The cells are summed up in
[the ledger](../../test/loadtest/sysbench/ledger/2026-12-13/capacity.md), as column D.

### Tick period

One `all` process, generator on the same box, three rounds. `adaptive` doubles the pause up to a second
while ticks find nothing.

| Load | | adaptive from 50 ms (default) | adaptive from 20 ms | fixed 50 ms | fixed 20 ms |
|---|---|---|---|---|---|
| idle | commits/s | 32 | 33 | 51 | 78 |
| 10 runs/s | start p50, p99 ms | 12.5, 37 | 12.0, 36 | 12.7, 30 | 12.0, 31 |
| 10 runs/s | commits per run | 26.3 | 26.5 | 28.3 | 30.8 |
| 50 runs/s | start p50, p99 ms | 16.1, 28 | 16.1, 39 | 16.1, 34 | 15.8, 28 |
| 50 runs/s | commits per run | 11.3 | 11.1 | 11.5 | 12.3 |
| 300 runs/s | start p50, p99 ms | 15.3, 65 | 15.2, 69 | 15.9, 198 | 15.1, 47 |
| 600 runs/s | start p50, p99 ms | 35, 221 | 33, 802 | 39, 387 | 30, 291 |

The p99 at 300 and 600 differs more between the rounds of one setting than between the settings. A claim
forces its own tick, so the period does not decide when a run starts. The default stays: 50 ms, backing
off to 1 s.

### Where the claim tail of the split came from

An earlier run had a claim wait p99 of about 340 ms on the split at 600 worker runs a second, against 69 ms
in `all`. Two causes, neither of them the split itself:

- **Flushes.** That run had fsync on and the generator on the same box. See the disk above.
- **Slots.** An executor started with 25 slots (`WORKER_CONCURRENCY`) and grew the limit one step every
  three seconds, up to 100 (`ADAPTIVE_CONCURRENCY_MAX`). A run holds its slot for longer in the split,
  because the task goes to the gateway and back through Postgres, so the split needed more slots than `all`
  and met the limit first. Watched ten times a second, runs queued while Postgres sat idle, until the next
  step of the limit came.

The default start is now the maximum, 100. One engine, one gateway, rounds in turn:

| Load | | Start at 25 | Claims of 100 runs, not 50 | Start at 100 | Start and maximum at 200 |
|---|---|---|---|---|---|
| worker, 800 runs/s, six rounds | claim wait p99 ms | 47 (42 to 100) | 56 (43 to 137) | 43 (42 to 44) | |
| worker, 800 runs/s, six rounds | start p99 ms | 59 (51 to 112) | 69 (55 to 144) | 56 (54 to 61) | |
| HTTP, 1,200 runs/s | start p99 ms | 171 (145 to 1,148) | 114 (91 to 185) | 118 (118 to 166) | |
| every path, 800 runs/s, 3 ms to Postgres | start p50 ms | 1,344 | 1,766 | 164 | 51 |
| every path, 800 runs/s, 3 ms to Postgres | start p99 ms | 1,984 | 2,076 | 602 (356 to 847) | 151 (151 to 152) |

Claims of 100 runs had three worker rounds. Their HTTP and 3 ms figures were paired with rounds of their
own at 50, which gave 176 ms (108 to 248) and 1,720 ms (1,645 to 2,001). That is no clear gain without the
delay and none with it, so `MAX_DEQUEUE_BATCH_SIZE` stays 50.

In `all` a start at 100 took the HTTP start p99 at 1,200 a second from 62 to 45 ms. CPU, memory, statements
and commits a run were level or lower. With a distant database 100 slots are still few: a run holds one for
about 0.1 s there, so one engine stops near 900 runs a second while its CPU and its connections are free.
Raise `ADAPTIVE_CONCURRENCY_MAX` there. At the time the default maximum stayed at 100, because it is
also the most calls one process makes at once to the services of customers. It is 300 now, with claims of up to 100
runs, and the start is still the maximum. The runs of connected workers no longer count: they have slots of their own.

Endpoint of 100 to 200 ms, a backlog of 12,000 HTTP runs (6,000 at 100 slots), one executor on a box of 4 CPUs with
Postgres (fsync on, 24 connections) and the endpoint on it, two rounds in opposite order:

| Slots | Claims up to | Runs/s | Commits per 1,000 runs | Runs per claim | Claiming loop busy |
|---|---|---|---|---|---|
| 100 | 50 | 562, 562 | 1,599, 1,606 | 8 | 24%, 24% |
| 200 | 50 | 1,101, 1,077 | 1,282, 1,264 | 16 | 30%, 34% |
| 200 | 100 | 1,091, 1,022 | 1,296, 1,278 | 16 | 29%, 40% |
| 300 | 50 | 1,441, 1,400 | 1,207, 1,244 | 23 | 47%, 52% |
| 300 | 100 | 1,472, 1,471 | 1,142, 1,156 | 23 | 48%, 45% |
| 500 | 50 | 1,701, 1,327 | 1,067, 1,110 | 34 | 76%, 82% |
| 500 | 100 | 1,289, 1,505 | 1,093, 1,062 | 44 | 80%, 77% |

Past 300 the box is the limit and the rounds disagree. There the one loop that claims is busy most of the time, so 500
is the most the setting takes.

### Pool shares of every mode

`g-paths` at 600 and 800 triggers a second, with 200 reads a second and the SDK calls of a third of the
runs. Two rounds; refusals are a round's, of 18,000 and 24,000 triggers and 6,000 and 8,000 of each SDK
call. A budget of 50 connections a process, so 50 in `all` and 150 in `e1`. Slots started at 25.

| Delay, triggers/s | | `all` 50 | `all` 80 | `e1` |
|---|---|---|---|---|
| 0 ms, 600 | start p99 ms; anything refused | 60; 0 | | 140; 0 |
| 0 ms, 800 | start p99 ms; triggers refused | 252; 27 (0 to 54) | | 367; 0 |
| 3 ms, 600 | triggers; heartbeats refused | 0 to 282; 1,159 | 0; 0 | 0; 0 |
| 3 ms, 600 | start p99 ms | 1,257 | 422 | 674 |
| 3 ms, 800 | triggers; heartbeats refused | 0 to 40; 3,352 | 0; 1,174 | 52; 1,418 |
| 3 ms, 800 | start p99 ms | 1,769 | 1,415 | 2,267 |

The most connections each pool had in use at a reading, in any of these loads or the worker ones:

| Pool | `all` 50 | `api` | `engine` | `gateway` |
|---|---|---|---|---|
| `trigger` | 10 of 11, refuses in worker mode at 3 ms | 18 of 20, refuses 1% there at 800 | | |
| `api` | 12 of 12, refuses | 19 of 19, refuses at 800 | | |
| `dispatch` | 10 of 10, waits of 4 to 6 ms | | 27 of 27, waits of 4 ms | 23 of 35 |
| `background` | 3 of 3, waits of 8 ms | 1 of 7 | 8 of 8, waits of 4 to 13 ms | 2 of 15 |

- **`engine` and `gateway`: nothing to change.** With no delay the dispatch pool of an engine never had more
  than 18 connections out. It filled only for worker runs at 600 and 800 a second with 3 ms, where 4,500
  acquires over 25,000 runs waited 4 ms each and nothing was refused. The gateway always had connections
  left.
- **`all` and `api`: the shares stay.** With no delay nothing was refused below 800. With 3 ms the API pool
  fills first because an SDK call makes several round trips, and the trigger pool has no connections to give
  it: smaller trigger pools refused triggers when they were measured for the section above. What helps is the
  budget. A database 3 ms away needs `DB_MAX_CONNS=80` for 600 runs a second in one process, or a split.
- **A worker trigger costs a distant database more.** The trigger of an HTTP job is one statement. That of a
  worker job is a transaction of about seven round trips, because its route follows from the version the
  insert pins. At 600 a second with 3 ms `all` refused 18% of the worker triggers and `e1`, with 20
  connections for them, 0.01%; at 800 `e1` refused 1%.

### Half an hour on split processes

`api=1,engine=2,gateway=1` with 100 slots an engine, at 800 HTTP runs a second, which is about 70% of the
1,200 this shape held, with 100 inbound events a second on top. The limits of [queue health](queue-health.md)
were on, and the verdict was a pass. No limit moved.

| | |
|---|---|
| Runs | 1,434,953 in 30 minutes; 0.35% of the triggers refused, all accepted runs finished |
| Start p50, p99 | 27, 108 ms |
| Claim wait p99 | 66 ms |
| Box CPU; `api` and each engine | 76%; 50% and 39% of a core |
| A run | 5.6 statements, 2.8 commits, 21 kB of WAL |
| Unread ticks | 2 at most |
| Oldest snapshot | 0.33 s at most |

The refusals came in bursts of about a second, with the checkpoints: at 17 MB of WAL a second the default
`max_wal_size` of 1 GB starts one about every 23 seconds. Raise it for a load like this one.

On disk the 1.44 million runs took 5.6 GB in `event_outbox`, 2.0 GB in `runs` and 473 MB in `run_events`.
`event_outbox` has a partition a day, so its rows go with a partition and not one by one.

### Dead rows of `run_events` and `events`

The question was whether either needs partitions: yes if dead rows end above 20% of the live ones, or if
vacuum cannot keep the oldest snapshot under 60 seconds. Three loads of 800 runs and 100 inbound events a
second. The rows of a finished run stay for whole days, so a short load deletes nothing by itself. In the
third, every row finished after 280 seconds was dated 32 days back, and the retention passes then deleted
them while the load went on.

| Load | `run_events` dead, end and highest | `events` dead, end and highest | Oldest snapshot |
|---|---|---|---|
| 30 minutes | 0%, 0% | 0.5%, 5.4% | 0.33 s |
| 15 minutes | 0%, 0% | 2.1%, 5.8% | 0.48 s |
| 17 minutes with a delete of everything old | 0%, 296% | 1.3%, 101% | 0.50 s |

The highest values leave out the first minute, when the tables are nearly empty. **Neither table is
partitioned.** Rows of `run_events` are only inserted, so the one thing that makes them dead is retention.
The third load is the worst case of that: 212,319 runs, more than were left, went in one pass of about a
minute. The next vacuum had removed every dead row of `run_events` within 40 seconds of the pass, and those
of `events` within 40 seconds of theirs. The claim wait p99 went from a median of 30 ms before to 53 ms
during the pass. In steady use a pass removes what five minutes of load left behind, which is 0.35% of
the table with one day of retention.

That pass also shows the limit of retention: it may work for a minute in every five, so it deletes about 700
runs a second at most. An installation that runs more than that all day keeps more than its retention says.
The third load reads "not held" in its own report, because the harness counts a deleted run as one that never
finished. 0.04% of its triggers were refused.

### Alert thresholds

| Alert | Checked against | Result |
|---|---|---|
| A database pool refuses more than 1 request a second | the 30 minute load, which is healthy | fired: the five minute rate was above 1 for 645 s and reached 10.7. Changed to above 1 a second and above 1% of all requests |
| Half the worker streams lost in 15 minutes | 100 streams under load in every shape | none lost; kept |
| Oldest queued run 60 s | every held load | under 2 s; kept |

## Decisions taken without asking

- One round for schedules, the 5 level DAG, job chaining, both SSE areas and tenants, for time
  (see above). Schedules is the only area of the brief's headline list that got one round; its
  cell takes about nine minutes because it waits for the cron minute, and three rounds of four
  columns would have added 100 minutes.
- Log drains are not measured: a drain refuses a loopback receiver in every revision and the box
  has no second host. The area has a row and says so.
- The harness warms every rate area before measuring (one unrecorded step at the first rate),
  and the first rung of a burst area is its own warm-up.
- The run stopped once, to move schedules to one round: the schedules cell of A that was running
  was discarded and the matrix resumed with the cells already measured kept (`-resume`). The
  box was not rebooted between.
- The B schedules cell failed its setup once (`POST /v1/jobs/batch` answered 500 "security context
  commit failed"). It was removed and rerun at the end on the same box, and held 4,000. It is
  in the matrix as the rerun. The 500 came from the server at that commit, not the harness, and
  did not recur on the rerun or in any other cell of any column.
- The stage latencies split a start into trigger to queued, queued to claimed and claimed to
  endpoint, from the timestamps the database stamps. They exist for B, C and D; master has no such
  stamps.
- D was built from the working tree at `731614ee2`; the sysbench harness is this branch's, whose
  server code is identical to `731614ee2`.

## Harness changes in this run

- `-rounds` repeats every cell on a fresh database and server, `-single-round-areas` names the
  areas that run once, and `-resume` skips the cells already measured. Round one of every area
  runs before round two, and the order of the binaries rotates from round to round.
- The report has four columns, the median with the range, a noisy mark, the three comparisons of
  D, the stage latencies, a cost summary and a `chart` array in `capacity.json` with one row per
  column of every area (maximum load, throughput, the primary latency, statements, commits, WAL
  bytes, Postgres and server CPU per unit, all as median, min, max and the value of each round).
- `capacity.sh` takes four refs, `-r`, `-1`, `-b` (use the binaries in the output directory) and
  `-R` (resume), and sets `SYSBENCH_STATEMENT_TRACK=top`.

## Rerunning

`test/loadtest/sysbench/capacity.sh -r 3 -1 <areas>` builds the four refs, runs the matrix and
rewrites `capacity.md` and `capacity.json` next to this file. This file is written by hand and is
appended to the generated report; it is not regenerated. With no refs it measures `ac094a3c8`,
`950e5aa80`, `f35d1942b` and the head of v2-local. `-a 01-http-runs -c default` reruns one area and
leaves the other cells in place. Plan on about 65 minutes a round for every area on every column
on 4 vCPU and 8 GB, and nothing else on the box while it runs.
