# Parked runs of many keys

## Promise

After a release of the parked runs of a job with `max_concurrency` and `max_concurrency_per_key`, no place of the
job stays free while a run waits whose key has room, however many runs of full keys are ahead of it. Neither
limit is passed.

## What each action stands for

| Action | Code |
|---|---|
| `Park` | a claim that finds no room parks the run (`run_parked`) |
| `Finish` | the end of a run, whose trigger on `run_slots` calls `queue_release_parked` with the freed key |
| `Sweep` | `PgQueQueue.ReleaseParkedRuns`, and the trigger on `jobs` after a limit is raised: no key is named |
| `Chosen` | the choice in `queue_release_parked` (migration `000126_release_parked_per_key`) |

`View` is the 1,000 runs the function reads first. `PerKeyLook` is the step over every waiting key, which it takes
only when that view was cut short and does not fill the room.

## Run

From `apps/strait`: `scripts/check-specs.sh parked-keys`

| Configuration | What is different | Result |
|---|---|---|
| `ParkedKeys.cfg` | nothing | passes |
| `ParkedKeysBroken.cfg` | no step over the waiting keys | the runs of a full key fill the view and break `NoFreePlaceWasted` |

## Bounds and limits

Three keys, seven runs, a job limit of two, a key limit of one and a view of two. A released run runs at once and a
release is one step, because it holds the park lock of the job. Priorities, runs with no key, runs that may not
start yet, the events and the claim are left out; [returnbatch](../returnbatch/README.md) has the events. A job with a
key limit alone is left out too: there a freed key makes room for no other, so the function looks at every key only
when no key is named.
