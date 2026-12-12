# Project state gate

## Promise

A node refuses a write to a suspended project at most `projectStateMaxAge` after the suspension
commits, with or without being told about it. A node that is told refuses from then on.

## What each action stands for

| Action | Code |
|---|---|
| `Suspend` | the commit of `store.SetProjectSuspended` or `store.DeleteProject` |
| `BeginRead` | `projectStateCache.get` missing, then `store.GetProjectState` |
| `EndRead` | `projectStateCache.put`, under the cache lock |
| `Invalidate` | `projectStateCache.invalidate`, from the request's commit hook, the cache bus, or the outbox relay's broadcast of `project.suspended` and `project.deleted` |
| `Usable` | `projectStateCache.get` returning a hit, or the answer of a read it joined |

Requests that miss while a read of the same generation runs join it. A joined answer is used under
the same rule as a cached one: past `projectStateMaxAge` from the start of its read, the request
reads for itself. A request that comes after an invalidation has another generation, so it never
joins a read that began before it.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/project-state
everystate ProjectState.tla                                                  # exit 0
everystate -config ProjectStateBroken.cfg ProjectState.tla                   # exit 12, RefusedWithinBound
everystate -config ProjectStateBrokenNoGeneration.cfg ProjectState.tla       # exit 12, InvalidationSticks
```

The broken configurations remove one guard each:

- `ProjectStateBroken.cfg` ages an entry from when it is cached. A read that began before the
  suspension and returns late is then served past the bound.
- `ProjectStateBrokenNoGeneration.cfg` caches a read although an invalidation arrived while it was
  in flight, which puts the old state back on a node that was told.

## Bounds and limits

Two nodes, six clock ticks, a maximum age of two, one suspension. Resume and revive are not
modelled: a stale "suspended" answer refuses a write it could admit, which the same bound ends. A
request that has passed the gate is not stopped by a later suspension, as before the cache; a new
run still checks that its project is not deleted in the statement that inserts it.
