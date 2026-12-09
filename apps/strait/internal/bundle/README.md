# bundle

The portable form of a project's configuration: jobs, workflows, environments and webhook
subscriptions as one versioned YAML document, with a diff against what a target project already has. It is
a library for configuration as code. No route or loop calls it in the server today; it is built and
tested so the export and import routes can wrap it.

## Interface

- `Bundle`, `Resources`, `JobSpec`, `WorkflowSpec`, `WorkflowStepSpec`, `EnvironmentSpec`,
  `WebhookSubscriptionSpec`: the document, with `Version` (`"1"`).
- `Export(ExportInput)` and `ExportBundle(...)`: build a bundle from stored rows. A workflow step whose
  job has no slug fails with `MissingJobSlugError`.
- `MarshalYAML(*Bundle)` and `UnmarshalYAML([]byte)`.
- `ComputeDiff` and `ComputeDiffWithSubscriptions`: one `DiffEntry` per resource with an action
  (`DiffAction`): `CREATE`, `UPDATE` or `SKIP`. `DependencyOrder()` is the order to apply resource
  kinds.
- `NewImportResult(diff, failures)`: tallies an apply, marking failed entries by index.
- `RedactWebhookURL(raw)` and `RedactedPlaceholder`: secrets and URL credentials never reach a bundle.

## Hides

The YAML tags, how subscriptions are matched against existing ones, and the tally rules.

## Seams

None. It takes plain slugs and rows, not a store.

## Edges

Imports `domain`. Imported by nothing in the server yet (only the depguard model lists it).

## Data

None. It reads rows its caller passes and writes nothing.

## How it works

1. `Export` maps rows to specs, replacing every secret with `RedactedPlaceholder` and stripping webhook
   URL queries and userinfo.
2. A caller marshals it to YAML for storage in a repository.
3. An import unmarshals, calls `ComputeDiff` with the slugs the target has, and applies entries in
   `DependencyOrder()`; `NewImportResult` reports what applied and what failed.

## Invariants and gotchas

- A bundle never holds a secret. Add a new sensitive field to the redaction in the same change that
  adds it to a spec.
- Resources are keyed by slug, not id, so a bundle moves between projects. A resource with no slug
  cannot be exported.
- `Version` changes only with an incompatible format; readers must refuse a version they do not know.

## Testing

Unit tests cover round trips, redaction (including a security test of the YAML output), diffs and
edge cases. Scenario prefix: `BUN`.

## Changing it

When routes start to use it, they go through `internal/api` with a permission and an OpenAPI entry, the
user docs describe the format, and the depguard model lists the new edge.
