# packages/monitoring

Prometheus alerting rules and Grafana dashboards for Strait production monitoring.

## Source Of Truth

This package owns shared production rules and dashboards. Built-in Go service dashboards live under `apps/strait/monitoring/grafana`.

## Files

| File | Purpose |
|------|---------|
| `alerts-strait-core.yaml` | Alert rules for dispatch errors, queue depth, latency, consumer lag, WAL growth, replication slot health, background task failures, and more |
| `alerts-authz-rbac.yaml` | Alert rules for authorization failures (403 rate), permission cache hit ratio, and audit event insert errors |
| `grafana-authz-rbac-dashboard.json` | Grafana dashboard for AuthZ/RBAC metrics: HTTP 401/403 rate, permission cache hit ratio, RBAC mutations, audit event insert errors, and webhook delivery failures |

## Alert groups

- **strait-core** -- dispatch health, queue health, consumer lag, WAL/replication, connection pool, error rates
- **strait-authz-rbac** -- forbidden rate spikes, permission cache churn, audit write failures

## Usage

These files are loaded by Prometheus (`rule_files` directive) and Grafana (dashboard provisioning) in production deployments. The self-host Compose observability profile mounts this directory at `/etc/prometheus/rules` and loads the rules through `rule_files`; it does not run Grafana or Alertmanager, so alert delivery needs an external Alertmanager. These files are not referenced directly by application code.

## Validation

When alert rules or dashboards change, the telemetry tests check that every referenced metric is registered and validate the PromQL shape. Validate the docs that mention monitoring too:

```bash
cd apps/strait && go test -count=1 ./internal/telemetry/...
cd apps/docs && bun run lint
```

If a live Strait instance is available:

```bash
cd apps/strait/monitoring
METRICS_URL=http://127.0.0.1:8080/metrics ./check-scrape-coverage.sh
```
