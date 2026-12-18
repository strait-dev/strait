# config

The one place the process environment becomes typed, validated settings. `LoadForMode` reads every
variable into a `Config` through `aconfig`, rejects a start that cannot work, and hands the struct
to `cmd/strait`, which passes the fields each module needs. No other package reads the environment
(a test enforces it). Every module with a setting calls it indirectly, through its constructor.

## Interface

- `LoadForMode(mode) (*Config, error)`: loads from the environment only (no files, no flags), applies the
  legacy and removed-variable rules, validates, and logs one summary line. A failure is a
  `*domain.ConfigError` naming the variable, or an `errors.Join` of every violated invariant from
  `Config.Validate`.
  `mode` is that of the `--mode` flag, which wins over `MODE`; empty leaves `MODE` as it is.
- `mode.go`: the mode names (`ModeAPI`, `ModeEngine`, `ModeGateway`, `ModeAll`), `ParseMode`, which refuses
  the old name `worker`, `OpsAddr`, and `LocalReadinessURL`, the endpoint a container's health check asks.
- `Config`: one field per variable, with `env`, `default`, `secret:"true"` and `min` tags. A field tagged
  secret is replaced by `[REDACTED]` in `Redacted`, `String`, `%v`, JSON and slog output; a new
  secret is hidden by tagging it, never by editing a list.
- `KnownConfigEnvNames()`: every variable the struct reads. The docs checks below use it.
- `ValidateDatabaseSSLMode`, `IsRelaxedDeploymentEnvironment`, `ApplyDBRuntimeParams`: shared
  helpers for the database settings and for deciding what a development environment may relax.
- `Config.UsageLimitsConfig`, `Config.SessionsEnabled`, `BlobConfig`: parsed views of grouped
  settings.

## Hides

How variables are parsed, which renamed and removed variables still work, the order of the
validators, and how secrets are redacted.

## Seams

None. Tests change the environment with `t.Setenv`.

## Edges

Imports `crypto`, `deadletter` and `domain`. Imported by `api`, `workers`,
`scheduler`, `store`, `cmd/strait` and `scripts/dump-openapi`; other packages take their settings as values.

## Data

None.

## How it works

1. `aconfig` fills the struct from the environment, applying each `default` tag.
2. `checkLegacyEnvNames`: a renamed variable works under its old name with one warning; both names
   set to different values is an error.
3. Post-load fixes: `ENCRYPTION_KEY_OLD` is split as a comma list, the two encryption key names
   mirror each other, and `EVENT_TRIGGER_RETENTION_DAYS` becomes a duration.
4. `warnRemovedEnvVars` logs one warning per removed variable still set (billing, plan, edition,
   dashboard email, the old change data capture settings, and the lifetimes of caches that are gone).
   The server keeps starting.
5. `checkUnknownStraitEnv` warns about each unknown `STRAIT_` variable and fails the start when
   `STRAIT_CONFIG_STRICT` is true. Names only; values can be secrets.
6. `validateLoaded` runs independent validators (required fields, ports, auth and sign-in, Redis,
   database shape and pools, ClickHouse, encryption and key provider, CORS, audit, usage, blob),
   then `Validate` checks every number against its least value, the settings that take one of a list
   (`LOG_LEVEL`, `LOG_FORMAT`, `WF_STALL_ACTION`), and the cross-field rules, for example
   `STALE_THRESHOLD >= 3 x HEARTBEAT_INTERVAL`.

## Invariants and gotchas

- A variable exists in three places and a test keeps them equal: the `Config` struct,
  `.env.example`, and the table in `apps/docs/configuration/environment-variables.mdx`
  (`TestCFG043EnvDocsListEveryVariable`). A variable for the dashboard goes in the
  `exampleOnlyEnvNames` map of that test; one removed from the server goes in `removedEnvVars`.
- A number or a duration must be above zero. One whose `0` means something, such as off or no
  limit, is tagged `min:"0"` and its row in the docs table says what; `min:"none"` is for one with a
  check of its own, such as a port. A new number is refused at zero until it is tagged.
- A setting that nothing outside this package reads fails `TestCFG123_EverySettingIsRead`.
  `WEBHOOK_DISPATCH_TIMEOUT` is listed there: webhook deliveries have a fixed timeout today.
- Error messages never repeat a database URL, an endpoint or a key: those hold passwords.
- A deployment that requires KMS never falls back to the local key, and KMS settings next to the
  local provider are an error, not silently unused. It also needs a KMS key for object storage, when there is a bucket.
- Outside development, `sslmode=disable` is refused unless `DATABASE_ALLOW_INSECURE_LOCAL` is set
  and the host is local. The known development placeholder values of `INTERNAL_SECRET` and
  `JWT_SIGNING_KEY` are refused outside development or test.
- Only `api` mode may connect through a transaction pooler (`DB_PGBOUNCER_MODE`, with
  `DATABASE_DIRECT_URL`). `engine`, `gateway` and `all` hold session locks and listen on their
  connections, so `directConnectionErrors` refuses the setting there, and a pooler port
  (`IsPoolerPort`) in any of their URLs. A pooler on another port cannot be told from a server.
- `DATABASE_PLATFORM_URL` and `DATABASE_PURGE_URL` select the roles that may span projects and
  delete a purged project's Record. Empty means the server uses the application role and keeps the
  Record. Do not widen what these roles do here; the grants live in migrations.
- A new setting needs a default that is safe for production, a validator when a bad value can
  silently misbehave, and a `secret:"true"` tag when it is a credential or a URL that can hold one.

## Testing

Unit tests cover defaults, overrides, validators, redaction (including a fuzz of `Load`), the
removed and legacy variable rules, and the docs equality above. `db_params_integration_test.go`
(`-tags integration`) applies the runtime parameters to a real server. Scenario prefix: `CFG`.

## Changing it

Adding or renaming a variable changes the struct, `.env.example`, the Mintlify table, and
`docs/architecture/` when it changes behavior. Removing one adds it to `removedEnvVars` so an old
deployment gets a warning rather than a surprise. A renamed variable goes in `legacyEnvNames`.
