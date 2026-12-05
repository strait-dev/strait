# Planning and implementing a change

The protocol for any non-trivial change, and always in plan mode. Strait v2 work follows the v2
playbook instead (see "Strait v2 plan" in `AGENTS.md`).

## 1. Before the plan

1. Read the request and its constraints, the user docs for the feature (see
   [architecture/overview.md](../architecture/overview.md#product-docs)), and the nearest code
   paths, including each touched module's `README.md`.
2. List every open question that could change scope, schema, API contracts, or user-facing
   semantics.
3. Ask all of them at once and wait for the answers.

Done when no open question is left that the docs or code cannot answer.

## 2. The plan

- Complete: it covers the work end to end, not only the first slice.
- Split into phases. Each phase is a coherent unit that can be checked on its own, and names its
  goal, the files to change or create, the tests to add or update, and the validation commands.
- Inline in the conversation. Write a plan file (`PLAN.md`, a design doc) only when the user
  asks for one.

Tests, docs, Huma route registration and OpenAPI, and `.env.example` change in the same phase
as the behavior they cover, never in a later one.

## 3. Each phase

1. Implement the phase as planned.
2. Run the validation commands in `AGENTS.md` section 7, adding the integration tests when the
   phase touches the database, queue, workflow, scheduler, or pub/sub.
3. When a check fails, fix small local causes and run again. When the fix needs far more work
   than the phase planned (an architectural change, schema rework, a cross-cutting refactor, or
   a requirement that turned ambiguous), stop, report it to the user, and wait.
4. Commit the phase with a Conventional Commit message once every check passes, with the hooks
   running.
5. Start the next phase without asking. Carry the whole plan through in one go.

Done when every phase is committed and its checks pass.

## 4. Holding to the plan

When reality forces a change to the agreed plan, stop, explain the change, and wait for the
user to confirm before going on. Scope grows only with the user's agreement, and every phase
passes its validation and commit gates.
