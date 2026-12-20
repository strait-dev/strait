# bundle

The portable form of a project's configuration: environments, job groups, jobs, pipelines, webhook
subscriptions, schedules and a record of its workflows, as one versioned YAML or JSON document. It carries every
setting a request can set, under the name it has there, with slugs in place of ids. It reads a document strictly,
names the path of each problem, compares it with what a project has, and gives the comparison a
checksum. It is a library: `internal/rest` reads the project, writes what a diff says and answers the routes.

## Interface

- `Bundle`, `Resources`, `JobSpec`, `RetryPolicySpec`, `JobGroupSpec`, `PipelineSpec`, `PipelineStepSpec`,
  `EnvironmentSpec`, `WebhookSubscriptionSpec`, `WorkflowSpec`, `ScheduleSpec`: the document, with `Version` (`"2"`). Read
  `JobSpec.IsEnabled`, `PipelineSpec.IsEnabled` and `WebhookSubscriptionSpec.IsEnabled`, not the field: what is
  omitted is on.
- `Export(ExportInput)` and `ExportBundle(...)`: build a bundle from stored rows, without secrets.
  `MissingJobSlugError`, `MissingEnvironmentSlugError` and `MissingReferenceError` report a row that points
  at one the caller did not pass.
- `Snapshot(ExportInput)`: the same resources with their secrets in URLs and `stage_notifications`, for `Diff` only.
- `MarshalYAML(*Bundle)` and `UnmarshalYAML([]byte)`. The read takes YAML or JSON. It also reads the old names of a
  field (`execution_mode`, `execution_window_cron`, `compensation_job_slug`, `compensation_timeout_secs`, `active`),
  because the manifest of a deployment keeps the document it was made with; a bundle is written with the new ones.
- `Check(*Bundle)`: slugs, duplicates, schedules, run windows, time zones, schemas, retry policies, the graph of the steps,
  and circles of parents and of sub-pipelines.
- `InvalidError` holds each `Problem` with its path, such as `resources.schedules[2].cron`. The read,
  `Check` and `Diff` return it.
- `Bundle.FillDefaults(Defaults)`: writes the default of each setting that is left out. `Defaults` holds those
  of the server's configuration; the others come from `domain`, where the API reads them too.
- `Diff(bundle, current)`: one `DiffEntry` for each resource of the bundle, with a `DiffAction`
  (`CREATE`, `UPDATE` or `SKIP`), the fields that change and the fields that need a value. A field of a step is
  `steps.<step_ref>.<field>`. `DependencyOrder()` is the order of the kinds; a parent environment and a
  sub-pipeline come before what uses them.
- `Desired` returns, for one entry, the resource an apply has to leave in the project, with the stored secrets in place.
- `SchedulePermissions(entries)`: the permissions that the schedule changes of a diff need, as a list: `schedules:write`
  and the trigger permission of each kind of target. The route checks them before the first write.
- `ApplySchedule(ctx, db, scope, entry, into)`: writes one schedule entry through a `ScheduleStore`, which
  `*store.Queries` is. `ScheduleInto` says which project and target, who asks, and the schedules the project has.
- `Checksum(key, projectID, entries)`: names a diff, so that an apply can prove it does what a person saw.
  `Stale(key, projectID, checksum, entries)` names the entries that changed since.
- `NewImportResult(diff, failures)`: tallies an apply, marking failed entries by index.
- `TextOfJSON(document)`: a JSON document as a text that `UnmarshalYAML` takes whoever wrote it, for a bundle that
  arrives as JSON and not as text: the manifest of a deployment.
- `CheckSecretFree(bundle)`: refuses a value that an export would hide, for a bundle that is stored as it is written.
- `RedactWebhookURL(raw)` and `RedactedPlaceholder`: what takes the place of a secret.

## Hides

The YAML library, how a JSON value is written as plain YAML, the normal form two resources are
compared in, how a subscription and a schedule are matched with a stored one, and the tally rules.

## Seams

`ScheduleStore`, with the two writes of a schedule. Everything else takes plain slugs and rows, not a store.

## Edges

Imports `domain`, whose checks `rest` uses on the same fields, and `crypto` for the secret formats. Imported by `rest`
(`bundle_routes.go`, `bundle_apply.go`, `deployment_versions.go`).

## Data

None of its own. It reads rows its caller passes, and only `ApplySchedule` writes, through the store it is given.

## How it works

1. `Export` maps rows to specs, replaces variables, the credentials of URLs and the texts of
   `stage_notifications` with `RedactedPlaceholder`, and `MarshalYAML` writes the result.
2. An import calls `UnmarshalYAML`, `FillDefaults` and `Check`, in this order. None needs a database.
3. It reads the rows of the project, calls `Snapshot`, then `Diff`, then `Checksum`.
4. An apply computes the same again inside its transaction, refuses when the checksum is not the one
   the caller sent, and applies the entries in order. `NewImportResult` reports the outcome.

## Invariants and gotchas

- An exported bundle, a problem, a diff and a checksum never hold a secret. Add a new sensitive field
  to `secrets.go` in the same change that adds it to a spec. `Snapshot` does hold full URLs, and so does
  `DiffEntry.CurrentURL`, a `domain.SecretValue`, and what `Desired` returns: never return or log them. The payload of a step, tags, run
  metadata and schemas are written as they are, as the API returns them.
- The signing secret and the webhook secret of a job never travel. `has_endpoint_signing_secret` and
  `has_webhook_secret` say that the job has one, and `NeedsValue` names it when the project has none. The server
  makes the signing secret of a new job, so that one is not asked for.
- A new job that calls an endpoint is refused when its `endpoint_url` is redacted: it has no URL to call.
- The checksum counts what the diff hides, such as the token of a URL, so it is made with a key of the server:
  a plain hash would let a caller try tokens. No read has the value of a stored variable, so a change of only
  that value is not seen, and a variable that the bundle gives a value is an `UPDATE` each time.
- `RedactWebhookURL` hides the user and the password, the query values, a query part without a key, and a part of the
  path in a format `crypto.SecretShapes` knows. A secret of another format in a path is exported.
- Never store `RedactedPlaceholder`. A placeholder keeps the stored value; `NeedsValue` lists those
  with no value to keep.
- A diff never removes. A resource or a variable the bundle does not name is left alone, so an apply
  must merge variables rather than replace them. The steps of a pipeline are one list: a step the bundle
  leaves out is named in the diff, and the API refuses it, as its own route does.
- Subscriptions match by URL: the exact one, or else the one whose URL exports to it. A redacted URL
  that fits none or more than one is refused, because two can differ only in a token. An export writes one
  for each URL: the active one, or else the first the caller passed.
- A bundle that leaves out the `kinds` of a subscription asks for every kind, as a stored one with none does. The order of
  the kinds and a list of all of them are no change.
- An import never creates a workflow: only its code does. A bundle that names one the project lacks
  is refused.
- `Check` looks only at what the bundle holds. Limits, permissions, the addresses of endpoints and the rules of
  each step type are the API's, and the store refuses a circle that goes through a pipeline the bundle does not name.
- Resources are keyed by slug, not id, so a bundle moves between projects.
- A schedule is keyed by its target and its name, so another name is another schedule and the old one stays. The slug of
  a workflow is its own only in its environment, so a schedule of a workflow says `environment_slug` too. A schedule
  that a bundle creates follows its target to the environment that target is in.
- Whether a schedule is paused does not travel, as for a job: an import that resumed what a person paused would start
  runs nobody asked for. A paused schedule that arrives in another project is not paused there.
- A diff lists the schedules of the project in the order of `ExportInput.Schedules` by id, and then the new ones. Apply
  them in this order: the schedule leader locks schedules in the order of their ids, and two orders would let an apply
  and the leader wait for each other.
- `ApplySchedule` writes only the fields that differ, so a change of the payload alone leaves the next time where it is.
- The schedules of an archived workflow are left out, as the workflow is.
- The read refuses unknown fields, so a field added to a spec needs a new `Version`. Version 1, in which a job or a
  pipeline held its cron, is refused with what to write in its place.
- A new field of a create or update request or of the stored type has to be carried here, or be left out with
  its reason in `TestBUN001_EverySettingTravelsInABundle` of `internal/rest`, which fails otherwise.
- Aliases, merge keys, more than 1 MiB, more than 128 levels and more than `MaxResources` resources
  are refused, so a small document cannot grow in memory.

## Testing

Unit tests cover round trips, redaction (including a security test of the YAML output), checks, diffs
and edge cases. `everySetting` gives each setting a value other than its default; the tests export it, read it
back, and change each field in turn. An integration test applies the schedules of one project to another. `FuzzTOOL112ImportBundle` takes any document through the read, the diff, a write and a
second read. Scenario prefix: `BUN`.

## Changing it

A change of the format changes `apps/docs/concepts/bundles.mdx` too. A new setting needs no code in the apply when a
request of `internal/rest` has it under the same name (`bundle_settings.go`), and an apply over a database is tested in
`internal/rest/bundle_apply_integration_test.go`.
