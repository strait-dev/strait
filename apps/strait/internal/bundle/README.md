# bundle

The portable form of a project's configuration: jobs, pipelines, environments, webhook subscriptions
and a record of its workflows, as one versioned YAML or JSON document. It reads a document strictly,
names the path of each problem, compares it with what a project has, and gives the comparison a
checksum. It is a library: no route or loop calls it in the server today.

## Interface

- `Bundle`, `Resources`, `JobSpec`, `PipelineSpec`, `PipelineStepSpec`, `EnvironmentSpec`,
  `WebhookSubscriptionSpec`, `WorkflowSpec`: the document, with `Version` (`"1"`). Read
  `JobSpec.IsEnabled` and `PipelineSpec.IsEnabled`, not the field: an omitted `enabled` means enabled.
- `Export(ExportInput)` and `ExportBundle(...)`: build a bundle from stored rows, without secrets.
  `MissingJobSlugError`, `MissingEnvironmentSlugError` and `UnsupportedStepError` report a row the
  format cannot carry.
- `Snapshot(ExportInput)`: the same resources with their full webhook URLs, for `Diff` only.
- `MarshalYAML(*Bundle)` and `UnmarshalYAML([]byte)`. The read takes YAML or JSON.
- `Check(*Bundle)`: slugs, duplicates, schedules, time zones, payload schemas and circles of parents.
- `InvalidError` holds each `Problem` with its path, such as `resources.jobs[2].cron`. The read,
  `Check` and `Diff` return it.
- `Bundle.FillDefaults(Defaults)`: writes the server's defaults where a job leaves them out.
- `Diff(bundle, current)`: one `DiffEntry` for each resource of the bundle, with a `DiffAction`
  (`CREATE`, `UPDATE` or `SKIP`), the fields that change and the fields that need a value.
  `DependencyOrder()` is the order of the kinds.
- `Checksum(entries)`: names a diff, so that an apply can prove it does what a person saw.
- `NewImportResult(diff, failures)`: tallies an apply, marking failed entries by index.
- `RedactWebhookURL(raw)` and `RedactedPlaceholder`: what takes the place of a secret.

## Hides

The YAML library, how a payload schema is written as plain YAML, the normal form two resources are
compared in, how a subscription is matched with a stored one, and the tally rules.

## Seams

None. It takes plain slugs and rows, not a store.

## Edges

Imports `domain`, whose checks `api` uses on the same fields. Imported by nothing in the server yet
(only the depguard model lists it).

## Data

None. It reads rows its caller passes and writes nothing.

## How it works

1. `Export` maps rows to specs, replaces variables and the credentials of webhook URLs with
   `RedactedPlaceholder`, and `MarshalYAML` writes the result.
2. An import calls `UnmarshalYAML`, `FillDefaults` and `Check`, in this order. None needs a database.
3. It reads the rows of the project, calls `Snapshot`, then `Diff`, then `Checksum`.
4. An apply computes the same again inside its transaction, refuses when the checksum is not the one
   the caller sent, and applies the entries in order. `NewImportResult` reports the outcome.

## Invariants and gotchas

- An exported bundle, a problem, a diff and a checksum never hold a secret. Add a new sensitive field
  to the redaction in the same change that adds it to a spec. `Snapshot` does hold full webhook URLs,
  and so does `DiffEntry.CurrentURL`, a `domain.SecretValue`: never store or return them.
- The checksum does not see a change to the value of a secret, only to which values are set.
- Never store `RedactedPlaceholder`. A placeholder keeps the stored value; `NeedsValue` lists those
  with no value to keep.
- A diff never removes. A resource or a variable the bundle does not name is left alone, so an apply
  must merge variables rather than replace them.
- Subscriptions match by URL: the exact one, or else the one whose URL exports to it. A redacted URL
  that fits none or more than one is refused, because two can differ only in a token.
- An import never creates a workflow: only its code does. A bundle that names one the project lacks
  is refused.
- Only steps that run a job can be exported. `Check` does not look for a circle of steps: the caller
  runs the pipeline checks.
- Resources are keyed by slug, not id, so a bundle moves between projects.
- The read refuses unknown fields, so a field added to a spec needs a new `Version`. Settings a spec
  does not carry are not exported, compared or restored.
- Aliases, merge keys, more than 1 MiB, more than 128 levels and more than `MaxResources` resources
  are refused, so a small document cannot grow in memory.

## Testing

Unit tests cover round trips, redaction (including a security test of the YAML output), checks, diffs
and edge cases. `FuzzTOOL112ImportBundle` takes any document through the read, the diff, a write and a
second read. Scenario prefix: `BUN`.

## Changing it

When routes start to use it, they go through `internal/api` with a permission and an OpenAPI entry, the
user docs describe the format, and the depguard model lists the new edge.
