# insights

The Insights module. It detects cost-spike anomalies for an organization by comparing today's
run cost with the organization's recent baseline, and it keeps the per-organization warning
and critical thresholds the detector uses. The scheduler's anomaly monitor calls it on a
timer; the API calls it to read and change thresholds and to list current alerts.

## Interface

**Service** (`service.go`), built with `NewService(store)` (nil store returns a nil service):

- `ConfigFor(ctx, orgID) (AnomalyConfig, error)`: the defaults, with the org's stored
  thresholds replacing the warning and critical multiples when the org has a row.
- `DetectAnomalies(ctx, orgID) ([]AnomalyAlert, error)`: runs detection for one org with its
  thresholds.
- `GetAnomalyConfig(ctx, orgID)` and `SetAnomalyConfig(ctx, orgID, warning, critical)`: read
  and write the thresholds the API exposes.

**Detector** (`anomaly.go`): `NewAnomalyDetector(CostReader)` and
`NewAnomalyDetectorWithConfig(CostReader, AnomalyConfig)`. `DetectAnomalies(ctx, orgIDs)`
returns one `AnomalyAlert` per org whose spend ratio (today over the baseline daily average)
reaches a threshold. Severities are `warning`, `high`, and `critical`; `high` is the midpoint
of the other two unless the config sets it.

**Seams**: `CostReader` (an org's cost rows over a period), `SettingsStore` (thresholds and
the list of orgs with recent cost), and `Store` (both).

## Hides

How thresholds are stored, how the baseline is computed, and how an org is discovered. Callers
see alerts and a config, not rows.

## Seams

- **Cost reader** (`CostReader`): `usage.CostPGStore` reads the cost meters in `usage_daily`. Fakes in tests.
  Hypothetical: one real adapter.
- **Settings store** (`SettingsStore`): `PgStore` reads and writes `anomaly_settings`. Fakes in
  tests. Hypothetical: one real adapter.

## Edges

Imports `internal/usage` (the cost record type and the cost store) and `pgx`. The scheduler's
anomaly monitor, the API's analytics routes, and `cmd/strait` wiring import it.

## Data

Owns `anomaly_settings` (`org_id` primary key, `warning_threshold`, `critical_threshold`,
timestamps; migration `000008_usage`). It reads `usage_daily` and `projects` through the usage cost store.

## How it works

1. The monitor lists orgs with cost in the baseline window (`ListOrgIDsWithCost`).
2. For each org, `ConfigFor` loads thresholds; with no row the defaults apply.
3. The detector reads the org's cost rows for the baseline window and today.
4. With at least seven days of history it divides today's cost by the baseline daily average
   and classifies the ratio against the thresholds.
5. The monitor turns each alert into a notification on the org's projects' channels.

## Invariants and gotchas

- Detection stays off until seven days of history exist, so a new org never alerts.
- A stored row replaces only the warning and critical multiples; `high` is recomputed as their
  midpoint.
- A threshold of zero or below in a stored row is ignored and the default applies.
- Thresholds are per organization, not per project. The organization is the `org_id` on the
  project.
- Cost comes from the `compute_cost`, `token_cost`, and `reported_cost` meters in `usage_daily`;
  the run count in the cost reads comes from `runs`.
- Two amounts are judged on their own and never added: spend (`compute_cost`) and reported cost.
  Each can raise an alert, told apart by `kind`. A day with only reported cost is a day of history
  for reported cost and not for spend.
- The monitor keeps one cooldown per organization and kind. Runs decide what they report, so an
  alert about it must not silence one about spend.
- The notification sent to project channels holds `kind` and no organization amounts.

## Testing

Unit tests use a fake `Store`. Scenario ID prefix: `INS` (cost anomaly rows INS-070 to
INS-083).

## Changing it

A new threshold or severity changes `AnomalyConfig`, the `anomaly_settings` columns (a new
migration), the API response, OpenAPI, the glossary, and this README. A change to which table
the cost comes from changes `internal/usage` and the data section here.
