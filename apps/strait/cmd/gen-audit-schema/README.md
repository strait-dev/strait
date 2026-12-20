# cmd/gen-audit-schema

Generates the JSON Schema (Draft 2020-12) that describes every audit action the server can write, so
external SIEM integrations and compliance reviewers can validate exported audit payloads.

## Interface

`go run ./cmd/gen-audit-schema > internal/rest/audit_schema_generated.json` from `apps/strait`. The output
is deterministic: the same registry always gives the same bytes.

## Invariants and gotchas

- `TestAuditSchemaGeneratedIsFresh` fails when the committed file differs from the registry, so adding
  an audit action means regenerating the file in the same change.
- The schema is a public contract of the audit export. Removing an action or changing a payload field is a
  breaking change for those integrations.
