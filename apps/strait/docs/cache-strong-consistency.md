# Strong Cache Consistency Audit

This matrix is the source of truth for namespaces that must reject stale cache
fills across replicas. Keep it in sync with `internal/cache/strong_policy.go`.

Each mutation updates or invalidates the cache itself. As a repair path, a capture trigger on the
source table publishes an event on the outbox topic, and the event relay broadcasts the
invalidation again.

| Namespace | Key | Version source | Mutation paths | Sync path | Cachebus path | Outbox topic | Failure mode | Tests |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `authn_keys` | `key_hash` | `api_keys.cache_version` | API key create, revoke, rotate, rotated-key transaction | Strong write-through for create/new key; version barrier for revoke/old key | update/invalidate `authn_keys` | `cache.api_key` | Fail closed; DB confirm before allow when freshness is uncertain | `TestStrongAPIKeyCache*` |
| `permission` | `project_id + user_id` | fills: the highest `cache_version` of the member row and its roles; a revocation: the time of the change | role create/update/delete; member assign/remove; resource/tag policy create/delete; system role seed | Strong invalidation barrier per affected user or project barrier | invalidate `permission_cleared` / `permission_project_cleared` after the server that made the change, or the relay for a role, cleared Redis; `permission` / `permission_project` when the server could not, and `permission` from the relay | `cache.project_role`, `cache.member_permission` | Fail open to DB | `TestStrongPermissionCache*` |
| `quota` | `project_id` | `project_settings.cache_version` | project settings updates and quota upserts | Strong write-through or barrier invalidation | update/invalidate `quota` | `cache.project_quota` | Fail open to DB | `TestStrongQuotaCache*` |
| `worker_job` | `job_id` | `jobs.cache_version` | job create/update/delete and dispatch-config mutations | Strong write-through for create/update; barrier for delete | update/invalidate `worker_job` | `cache.job` | Fail open to DB | `TestStrongWorkerJobCache*` |
| `api_job_dependencies` | `job_id + limit + cursor` | parent `jobs.cache_version` | dependency create/delete | Strong refresh or barrier after dependency-list version bump | update/invalidate `api_job_dependencies` | `cache.job_dependency` | Fail open to DB | `TestStrongJobDependencyCache*` |

## Project state gate

The API refuses writes to a suspended or deleted project from an in-process cache of project
states (`internal/rest/project_state_cache.go`, namespace `project_state`). It is not one of the
tiers above, because it never relies on an invalidation arriving:

- An answer is used for at most 2 seconds after the read that produced it began. That bounds how
  long any node can admit a write after a suspension or delete commits, with Redis and the outbox
  relay down.
- The node that makes a change drops its answer when the request commits and publishes an
  invalidation on the cache bus. The outbox relay publishes one again for `project.suspended`,
  `project.resumed`, `project.deleted` and `project.revived`.
- An invalidation also keeps a read that is in flight from caching the old state
  (`specs/project-state`).

Handlers that change the project itself (delete, settings, audit retention) read the database,
and the statement that inserts a run still checks that its project is not deleted.

## One round trip for an API key request

A request that carries an API key reads the lockout of its address, the `authn_keys` entry of the key
and the `quota` entry of the project in one pipeline (`internal/rest/auth_prefetch.go`). The project is
only known from the key row, so the process keeps a hint of which project each key belonged to when
it last authenticated (`keyProjectHints`, bounded, never shared). The hint is a guess, and it is
checked, not trusted:

- The key entry in the pipeline is served by the tier only when `GetConsistentVersioned` would have
  served it: not a barrier, and not older than a floor this process holds
  (`Tier.GetConsistentVersionedPrefetched`). Anything else is read the ordinary way, so a revocation
  written by another node is met in the same round trip whatever the hint says.
- The quota read is attached to the request only when the key row names the project that was
  guessed. A guess that differs is dropped, the hint is corrected, and the quota of the key's own
  project is read when the rate limit needs it. A guessed quota is never loaded from the store, only
  read from the shared cache, and `quotaCache.Get` takes a carried read only for the project it names.
- A request that is refused, because the address is locked out or the key is revoked, expired or
  unknown, drops the quota read and forgets the hint.

The pipeline is sent under the lockout's Redis use (`auth_lockout`: its deadline and breaker), the
strictest of the reads in it, so the lockout read is not given the shorter deadline of a cache read.
`strait_auth_key_hint_total{result}` counts `hit`, `miss`, `mismatch` and `refused`. `specs/key-hint`
checks that a wrong hint never applies another project's quota and that a hint never stands in for
reading the key.

## Other caches

Immutable caches such as versioned job definitions and pipeline definitions are
not listed here because the version is part of the key and stale overwrites are
not possible.

## Validation

To see what a change to a cache does to the database, run
`apps/strait/scripts/cache-perf-validation.sql` on the build before and the build after it, under the same
workload. It counts the calls of the hot reads: API key lookup, `GetJob`, job health stats, job dependencies,
pipeline step listing, and pipeline run version reads.

Operational dashboards and alerts must include cache hit ratio, Redis L2
latency, fail-open rate, CAS rejects, cachebus lag, status read-model freshness,
and the age of the oldest unpublished outbox event. The baseline Grafana dashboard is
`apps/strait/monitoring/grafana/cache-coherence.json`; Prometheus rules live in
`apps/strait/monitoring/prometheus-rules.yaml`.
