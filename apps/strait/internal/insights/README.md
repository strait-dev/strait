# insights

The Insights module. It detects cost-spike anomalies for an organization by comparing today's
run cost with the organization's recent baseline, and it keeps the per-organization config the
detector uses: the warning and critical thresholds and the floor. It also detects jobs whose p95
duration or failure rate rises over its usual range. The scheduler's anomaly monitor calls it on a
timer; the API calls it to read and change the config and to list current cost alerts.

## Interface

**Service** (`service.go`), built with `NewService(store)` (nil store returns a nil service):

- `ConfigFor(ctx, orgID) (AnomalyConfig, error)`: the defaults, with what the org set
  replacing them. The monitor and the API both get their config here.
- `DetectAnomalies(ctx, orgID) ([]AnomalyAlert, error)`: runs detection for one org with its
  config.
- `GetAnomalyConfig(ctx, orgID)` and
  `SetAnomalyConfig(ctx, orgID, warning, critical, minAmountMicroUSD)`: read and write the
  config the API exposes. A nil floor keeps the current one.

**Detector** (`anomaly.go`): `NewAnomalyDetector(CostReader)` and
`NewAnomalyDetectorWithConfig(CostReader, AnomalyConfig)`. `DetectAnomalies(ctx, orgIDs)`
returns one `AnomalyAlert` per org and kind whose ratio (today over the baseline daily
average) reaches the warning threshold and whose amount today reaches the floor.
`AnomalyConfig.Severity` is the only severity rule: `warning`, `high`, or `critical`, where
`high` starts at 5x with the default thresholds and at the midpoint of the two otherwise.

**Job detector** (`job_anomaly.go`): `DetectJobAnomalies(ctx, reader, system, now)` returns one
`JobAlert` per job and figure (`JobMetricFailureRate`, `JobMetricP95DurationSecs`) that is over its
limit, the worst first.

**Seams**: `JobWindowReader` (how the runs of jobs ended, by window and by hour), `CostReader` (an org's cost rows over a period), `SettingsStore` (the config and
the list of orgs with recent cost), and `Store` (both).

## Hides

How the config is stored, how the baseline is computed, and how an org is discovered. Callers
see alerts and a config, not rows.

## Seams

- **Cost reader** (`CostReader`): `usage.CostPGStore` reads the cost meters in `usage_daily`. Fakes in tests.
  Hypothetical: one real adapter.
- **Settings store** (`SettingsStore`): `PgStore` reads and writes `anomaly_settings`. Fakes in
  tests. Hypothetical: one real adapter.

- **Job windows** (`JobWindowReader`): `*store.Queries` reads `run_stats`. Fakes in tests.
  Hypothetical: one real adapter.

## Edges

Imports `internal/usage` (the cost record type and the cost store), `internal/store` and `pgx`. The scheduler's
anomaly monitor, the API's analytics routes, and `cmd/strait` wiring import it.

## Data

Owns `anomaly_settings` (`org_id` primary key, `warning_threshold`, `critical_threshold`,
`min_amount_microusd`, timestamps; migration `000008_usage`). It reads `usage_daily` and `projects` through the usage cost store, and
`run_stats`, `jobs` and `endpoint_health_scores` through `internal/store`. Dispatch writes the health scores.

## How it works

1. The monitor lists orgs with cost in the baseline window (`ListOrgIDsWithCost`).
2. For each org, `ConfigFor` loads its config; with no row the defaults apply.
3. The detector reads the org's cost rows for the baseline window and today.
4. With at least seven days of history, and today's amount at the floor or above, it divides
   today's amount by the baseline daily average and grades the ratio.
5. The monitor turns each alert into a notification on the org's projects' channels.
6. In the same pass, the job detector takes every job that ended at least 20 runs created in the last
   hour. Its baseline is the hours of the 7 days before that had at least 5 runs, 24 of them or more.
   The limit is the average of those hours plus 3 standard deviations, and at least 0.1 for the failure
   rate, or half the average and 1 second for the p95.
7. The monitor writes each job alert as a `job.anomaly_detected` event, and the relay in `events`
   tells the channels.

## Invariants and gotchas

- Detection stays off until seven days of history exist, so a new org never alerts.
- The floor is $1 in a day (1000000 micro-dollars) unless the org set another. It applies to
  spend and to reported cost, each on its own amount. Zero turns it off.
- A row that holds the default thresholds grades like no row, so setting only the floor does not
  move `high`.
- A threshold of zero or below in a stored row is ignored and the default applies.
- The config is per organization, not per project. The organization is the `org_id` on the
  project.
- Cost comes from the `compute_cost`, `token_cost`, and `reported_cost` meters in `usage_daily`;
  the run count in the cost reads comes from `runs`.
- Two amounts are judged on their own and never added: spend (`compute_cost`) and reported cost.
  Each can raise an alert, told apart by `kind`. A day with only reported cost is a day of history
  for reported cost and not for spend.
- The monitor keeps one cooldown per organization and kind. Runs decide what they report, so an
  alert about it must not silence one about spend.
- Only a rise raises a job alert. Canceled and expired runs are not counted.
- `run_stats` files a run under the time it was created, so a job whose runs take longer than an hour
  is judged late. A job with few runs is never judged: an objective serves it better.
- A change that lasts becomes the usual range as its hours enter the baseline, and its alerts stop.
- One pass tells a project of at most 10 job alerts; the next passes tell of the rest. One job and
  figure is told once in 4 hours.
- A job alert carries the endpoint's health score when a call changed it in the window. A job whose
  environment replaces its endpoint URL shows none.
- The notification sent to project channels holds `kind` and no organization amounts.

## Testing

Unit tests use a fake `Store` and a fake `JobWindowReader`; `settings_integration_test.go` and
`anomaly_integration_test.go` run `PgStore` against PostgreSQL. Scenario ID prefix: `INS` (anomaly
rows INS-070 to INS-086).

## Changing it

A new threshold or severity changes `AnomalyConfig`, the `anomaly_settings` columns (a new
migration), the API response, OpenAPI, the glossary, and this README. A change to which table
the cost comes from changes `internal/usage` and the data section here.
