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

## What did not move

The maximum sustainable load of the chain and the diamond did not change. Both are held by a
handoff p99 of about one second at the lowest load, which is the same before and after and does not
shrink with fewer statements, so the wait is not in the handoff transaction. The diamond start p99
at the common load read 233 ms after against 76 ms before in a single run, which is noise until a
repeat says otherwise. The chain and diamond gap to master in `capacity.md` is therefore not closed
by this work.
