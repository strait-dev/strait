## How to read this run

- One round, one box (4 vCPU, 8 GB, Postgres and Redis in Docker on the same host). Read every
  figure as relative. A ladder step is a factor of 1.5 to 2 apart, so a maximum is only good to
  one step, and a step that sheds 1.5% against the 1% limit decides a whole row. A zero maximum
  means the first step already missed the objective; the last row of each table says which
  objective and by how much.
- A and B ran in the first pass, C ran last, all with the same harness on the same box. C is the
  head of v2-local at the time, `f35d1942b`. The first pass also ran C at `008e50888`, which was
  the head when the matrix started; those cells are kept in the raw results and the moves between
  the two heads are listed below.
- Every cell is valid: the customer endpoint never fails, and no cell had an endpoint circuit
  open. The circuit count of each step is the last row of its table.
- Pool rows (`DB_MAX_CONNS=200`) exist for HTTP runs, multi-tenant, the 1,000 stream workers,
  the 50 step chain, the diamond and job chaining, the areas whose load reaches the pool.
- Load units per area: triggers a second for the job areas, workflow runs a second for DAGs,
  chains a second for the chain area, and a batch size for the burst areas (fan-outs started
  together, schedules due at once, waiting runs resumed by one event, streams open together).

## Decisions taken without asking

- The brief named `f3d40a01a` as the base of v2-local, which was already behind. The branch is
  cut from v2-local and rebased onto its head, `f35d1942b`.
- B is `950e5aa80`, the v2 head benchmarked before the P3 work. It still builds.
- Log drains are not measured: a drain refuses a loopback receiver in every revision and the box
  has no second host. The area has a row and says so.
- SSE: the project activity stream is fed by change data capture on master, which the harness
  replaces with a fake, so the area measures the per run stream. The streams watch 10 runs held
  by a slow endpoint, 1,000 or 10,000 streams spread over them, and the figure is how long after
  a run ended each stream got the event. An open reads the run, so a busy pool answers 429 and
  the client opens again; the retries are in the extra figures.
- Event waits: each waiting run has its own event key (`{{run}}` in the key), parked at a modest
  rate because admission control sheds a 100 wide burst of workflow triggers. One prefix send
  resumes the batch and the figure is send to the next step starting.
- Webhooks are measured from the customer's answer to the first attempt at a local receiver.
- Setup calls (create workflow, key, subscription, batch) wait out a 429 and are not measured.
  A fresh server also gets 3 seconds before setup, because the first seconds of a fresh database
  shed setup calls.
- Dropped for time, in the order the brief gave: a second round, then the tuned rows of the areas
  that do not reach the pool. No area was dropped except log drains.

## Harness defects found and fixed during the run

- The shed rate and the error rate were divided by 100, so the 1% shed limit never applied. The
  first pass was discarded and rerun.
- Setup calls were not retried on 429, which failed five cells at setup. They were rerun.
- The Postgres container ran out of disk (47 leftover anonymous volumes, 37 GB) and the rerun
  of one batch failed with it. The harness now removes the volumes with the container, and the
  lost cells were rerun.

## Did v2 improve

Yes where the work moved from polling and scans to events and streams, no where one run now
costs more writes than it did.

- Better than master: API reads (master sheds 70% of the dashboard and list reads at 100 a second
  and spends 152 ms of Postgres CPU on one; v2 holds 400 a second at 7 ms), 10,000 SSE streams
  (master leaves 31 of them without the event), the 10,000 schedules area (master makes no
  progress with 1,000 due at once, v2 holds 1,000 to 4,000), the 5 level DAG, and webhook
  deliveries and job chaining (master misses the objective at the first step).
- About the same: 1,000 SSE streams, event waits up to 1,000 at `008e50888`.
- Worse than master: single project HTTP runs (master holds 200 a second, v2 holds 50), the
  diamond (50 against 10 at the head), the 50 step chain and the fan-out at the head, and event
  waits at the head (below).
- Cost per run is the cause of most of the worse rows. A plain HTTP run on master takes 58
  statements, 11 commits, 10.8 KB of WAL and 14.5 ms of Postgres CPU. On v2 it takes 90
  statements, 24 commits, 17.6 KB and 33.6 ms. The diamond takes 88 statements and 16 ms of
  Postgres CPU on master and 159 statements and 54 ms on v2, per step run (the cost unit of a
  workflow area is one step run).

## Moves between the two v2 heads

| Cell | `008e50888` | `f35d1942b` |
|---|---|---|
| Event waits, default | holds 1,000, send to next step p99 2.7 s | the send of 100 waits times out at 30 s (504) every time |
| Job chaining, default and pool 200 | 50 and 50 | 25 and 0 |
| Webhooks | 75 | 50 |
| Chain of 50 | 1 | 0 (0.5 in the pool row) |
| Worker streams, 100 | 0 | 100 |
| 5 level DAG | 0 | 5 |
| HTTP runs, tenants, SSE, reads, schedules | unchanged | unchanged |

The trigger token change (`dd3328f01`) did not lift single project HTTP runs: at the head it
still holds 50 a second and sheds 2.5% at 100.

## Next improvements, ranked by gap

1. Event send, a regression at the head. The send of one event to 100 waiting runs does not
   return within 30 s, where `008e50888` resumed 1,000 in 10 s. It reproduces on every run
   (`sysbench -capacity -areas 07-event-waits`). A bisect found `868e6496a`: settling admission
   at the end of the request made every later enqueue of the same request wait on a refill that
   only its own commit credits. `1a2862855` fixed it: 100 waits resume in 0.36 s and 1,000 in
   5.4 s, at 8 statements per wait.
2. Writes per run on the trigger and run path. 24 commits and 33.6 ms of Postgres CPU per HTTP
   run against 11 and 14.5 on master is why v2 holds a quarter of master's single project load,
   and what the shed is: admission control answers 429 when the pool is busy. The tuned pool row
   does not close the gap (50 against 100 on master), so it is not pool size.
3. Workflow handoff. The diamond holds 10 runs a second at the head against 50 on master, and
   its handoff p99 is 8.5 s at 25 a second. The chain of 50 and the fan-out of 1,000 hold one
   step less than before. The Postgres CPU per workflow run is 2 to 3 times master's.
4. 10,000 schedules due at once. `950e5aa80` held 4,000 and the head holds 1,000, with a start p99
   of 15 s at 1,000.
5. Job chaining and webhooks. Both hold 25 to 75 a second, and both lose ground between the two
   heads.
6. gRPC workers at 1,000 streams. The start p99 is 586 ms at 50 a second against 202 ms for
   `950e5aa80`, and the step above breaks on shed and a start p99 of 11 s.

The cost columns of each area table are the place to start for items 2 and 3: they list
statements, commits, WAL bytes and Postgres CPU per unit for the three binaries side by side.
`LOADDIAG_DIR=<dir>` makes the harness record Postgres statistics, profiles and the outbox state
for a cell, which is the next tool for these.

## Rerunning

`test/loadtest/sysbench/capacity.sh` builds the three refs, runs the matrix and rewrites
`capacity.md` and `capacity.json` next to this file. This file is written by hand and is
appended to the generated report; it is not regenerated. With no arguments it measures `ac094a3c8`, `950e5aa80` and
the head of v2-local; `-a 01-http-runs -c default` reruns one area and leaves the other cells in place.
