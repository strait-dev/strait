# Queue health

A load test can hold its latency while the database below it gets worse: dead rows pile up, a table
grows past its data, or the queue falls a little further behind every second. Those loads fail later,
not now. So [sysbench](../../test/loadtest/sysbench/README.md) reads the numbers below every
5 seconds of a load, and a number that rises past its limit fails the run.

## The numbers

Each metric is `<table or source>.<figure>`.

| Metric | What it is | A rise means |
|---|---|---|
| `<table>.dead` | Dead rows autovacuum has not removed yet | Writes make garbage faster than vacuum removes it |
| `<table>.dead_ratio` | Dead rows over all rows, from 1,000 rows up | The same, for a table that also grows |
| `<table>.bytes` | Size with indexes and TOAST | For a table whose rows come and go, bloat. For a history table, its history |
| `<table>.bytes_per_row` | Size over live rows, from 1,000 rows up | Bloat, for a table that also grows |
| `<table>.vacuums` | Vacuums since the database was made | Nothing by itself. Read it beside the dead rows: none means vacuum never came |
| `xmin.age_secs` | Age of the oldest open snapshot, without autovacuum's own | Something holds a transaction open, and no vacuum removes a row that died after it |
| `xmin.age_xids` | The same in transactions, with replication slots | The same; a slot shows only here |
| `pgque.tick_lag` | Ticks the slowest consumer has not read | The claim does not keep up with the triggers |
| `pgque.tick_lag_secs` | Age of the oldest tick it has not read | The same, as time |
| `pgque.batch_events` | Mean events in a batch since the last reading | Triggers outrun the ticks, so each claim reads more at once |
| `queue.wait_p99_ms` | p99 from queued to started, over the newest 1,000 runs that started | Runs wait longer for a claim |

The tables are the ones on the path of a run: `runs`, `run_attempts`, `run_slots`, `run_events`,
`strait_pgque_ready_events`, `event_outbox`, `enqueue_outbox`, `worker_tasks`, `timers` and `events`
(the inbound events). A partitioned table is the sum of its partitions. PgQue adds four entries:
`pgque_events` is the event tables of every route together, and `pgque_ticks`, `pgque_subscriptions`
and `pgque_retries` are its own. A table the database does not have is left out, so an older binary
is measured on what it has.

Some readings look bad and are not:

- `run_slots` and `pgque_subscriptions` are almost all dead rows between two vacuums. A slot lives as
  long as its run. Read `dead` and `bytes` there, not the ratio.
- `pgque_events` grows until PgQue rotates the tables, and then drops to nothing. Its rows never die.
- `pgque.tick_lag` is 0 or 1 on a healthy queue, since a batch is read as soon as it is made.
- Dead rows follow a sawtooth. Autovacuum looks at a table once a minute, so a load shorter than
  that shows only the rise of the first tooth.

## How a load is judged

For each metric, the first value is the median of the first third of the readings and the last value
is the median of the last third. A limit in
[`health-thresholds.json`](../../test/loadtest/sysbench/health-thresholds.json) has up to three
numbers:

- `rise` and `ratio`: the metric fails when the last value is above the first by more than `rise` and
  is more than `ratio` times the first. Both have to break. `rise` keeps a small number from failing
  because it doubled, and `ratio` keeps a large one from failing for its noise.
- `max`: the metric fails when the last value is above it, whatever the first was.

The verdict of a load is one of these:

- `pass`, or `fail` with the limits that broke.
- `too short to judge a rise`: fewer than 12 readings, which is under a minute. The rows and sizes of
  a table need 36, which is 3 minutes, so that each third covers one round of autovacuum. `max` is
  checked all the same.
- `not judged: the load was not held`: a capacity step over what the server can do. It falls behind
  by design, and the step already says so.

A burst area of the capacity matrix (a fan-out, schedules due together, a resumed event) does not
judge `queue.wait_p99_ms`. Its runs wait by design, and its objective is the time the batch takes.

The limits were set on 5 minutes at 300 triggers a second on 4 vCPU and 8 GB, once as one process and
once as `api=1,engine=2,gateway=1`; both pass. The same load with a transaction left open for 200
seconds fails on the dead rows of `run_attempts` and `run_slots` and on both `xmin` ages.

A metric with no limit is recorded and not judged. A wrong verdict is fixed by finding out what rose,
and only then by changing a limit; a limit that moves needs the run that shows why.

## Where the numbers are

- The raw readings are in the cell files of the run (`cells/*.json`, `steps[].health.samples`), or
  under `health` in the result file of a scenario.
- `capacity.json` has the first, last and highest value of each metric for every step, with the
  verdict.
- `capacity.md` has the main ones for the highest load the head build held.

A step of the capacity matrix is 12 seconds, so only a longer load judges a rise. For that, hold one
load with `-loads` and `-scale-duration`; the
[sysbench README](../../test/loadtest/sysbench/README.md#run-it) has the command.
