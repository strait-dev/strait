# Strong Cache Consistency Audit

This matrix is the source of truth for namespaces that must reject stale cache
fills across replicas. Keep it in sync with `internal/cache/strong_policy.go`.

Each mutation updates or invalidates the cache itself. As a repair path, a capture trigger on the
source table publishes an event on the outbox topic, and the event relay broadcasts the
invalidation again.

| Namespace | Key | Version source | Mutation paths | Sync path | Cachebus path | Outbox topic | Failure mode | Tests |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `authn_keys` | `key_hash` | `api_keys.cache_version` | API key create, revoke, rotate, rotated-key transaction | Strong write-through for create/new key; version barrier for revoke/old key | update/invalidate `authn_keys` | `cache.api_key` | Fail closed; DB confirm before allow when freshness is uncertain | `TestStrongAPIKeyCache*` |
| `permission` | `project_id + user_id` | `cache_namespace_versions(permission, key)` | role create/update/delete; member assign/remove; resource/tag policy create/delete; system role seed | Strong invalidation barrier per affected user or project barrier | invalidate `permission` / `permission_project` | `cache.project_role`, `cache.member_permission` | Fail open to DB | `TestStrongPermissionCache*` |
| `quota` | `project_id` | `project_quotas.cache_version` | quota upserts and project quota setting updates | Strong write-through or barrier invalidation | update/invalidate `quota` | `cache.project_quota` | Fail open to DB | `TestStrongQuotaCache*` |
| `worker_job` | `job_id` | `jobs.cache_version` | job create/update/delete and dispatch-config mutations | Strong write-through for create/update; barrier for delete | update/invalidate `worker_job` | `cache.job` | Fail open to DB | `TestStrongWorkerJobCache*` |
| `api_job_dependencies` | `job_id + limit + cursor` | parent `jobs.cache_version` | dependency create/delete | Strong refresh or barrier after dependency-list version bump | update/invalidate `api_job_dependencies` | `cache.job_dependency` | Fail open to DB | `TestStrongJobDependencyCache*` |

Immutable caches such as versioned job definitions and workflow definitions are
not listed here because the version is part of the key and stale overwrites are
not possible.

## Validation

Perf validation uses `apps/strait/scripts/cache-perf-validation.sql` before and
after enabling the cache overhaul under the same workload. The target call
counts are API key lookup, `GetJob`, job health stats, job dependencies,
workflow step listing, and workflow run version reads.

Operational dashboards and alerts must include cache hit ratio, Redis L2
latency, fail-open rate, CAS rejects, cachebus lag, status read-model freshness,
and the age of the oldest unpublished outbox event. The baseline Grafana dashboard is
`apps/strait/monitoring/grafana/cache-coherence.json`; Prometheus rules live in
`apps/strait/monitoring/prometheus-rules.yaml`.
