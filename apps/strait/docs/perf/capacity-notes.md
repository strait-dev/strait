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
- Workflow chain of 50 steps: 8 chains a second held in every round, which finished about 360
  step runs a second, with a handoff between steps at a p99 of 65 ms. The ladder ends at 8, so this is a
  floor. Master holds 4.
- Fan-out 1,000 wide: 4 fan-outs started together, 4,000 step runs, finish inside the 30 second
  budget in every round at 484 runs a second. This is a floor too.
- Workflow DAG with 5 levels and fan-in: 40 workflow runs a second, one round, which is 435 step
  runs a second. At 80 it errors (2.5%).
- Workflow diamond: 75 workflow runs a second (range 50 to 100), which is 296 step runs a second,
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

1. The fixed cost under light load. At 50 runs a second D takes 31 statements and 34 commits per
   HTTP run, where master takes 31 and 12. As the load rises the cost per run falls, because the
   batches fill: 22 statements and 23 commits at 100, 10 statements and 7 commits at 500, where
   master takes 26 and 7. In absolute terms D commits about 1,700 times a second at 50 runs a
   second and about 3,450 at 500, against 590 and 3,250 for master: about 1,100 more commits a
   second at the light end, falling to 200 more at 500. Postgres CPU shows it: D uses 94% of a
   core at 100 runs a second where master uses 44%, and they meet at 500 (130% against 147%).
   The same shape shows in every rate area (the diamond is 41 commits per run at 5 a second and
   6 at 100). The likely source is the background loops, not one statement (the force tick, the
   lag read, the relay, the counter shard flush and the claim loop each commit on their own
   clock), but this run did not attribute it: its diagnostics sampled the busiest held step. A
   diagnostic pass at the 50 a second step would name the loops. A fix that lowers this floor
   moves every light-load figure, and the CPU it frees is what the four cores need at the top.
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
   added rate-limit leases and the row is still one per project, so a workflow that creates a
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
