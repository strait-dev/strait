# access

The access module decides who a caller is and what they may do. The API calls it for every
authentication and permission check; it reads credentials and grants through small interfaces
the API wires to the store and its caches.

## Interface

- `KeyAuthenticator.Authenticate(ctx, clientIP, authorization)` verifies an API key and
  returns the `Actor` and the key row. It counts wrong keys against a `Lockout`.
- `SessionAuthenticator.Authenticate(ctx, clientIP, token, projectID)` verifies a dashboard
  session token, refuses ended sessions, and admits the user to the project: `projectID`, or
  the one the token names when that is empty. It scopes the role and membership lookups to that
  project before the API applies the request database scope, so forced RLS sees their rows. An
  `Actor` with no `RoleID` may only use the routes that check an organization role; the caller
  enforces that.
- `AuthenticateMachine(ctx, mappings, token, projectID)` admits a verified OIDC token that
  holds no project role, with the scopes its claim mappings give. It scopes the mapping and
  membership lookups to the project for the same reason. It refuses a subject that is or was a
  member of the project's organization. `MappingScopes`, `MachineClaimAllowed`, and
  `MachineScopeAllowed` are the rules a new mapping is checked against.
- `SupportAuthenticator.Authenticate(ctx, clientIP, authorization)` verifies the key of a support grant. Its
  `Actor` holds no permission, so `Authorize` refuses it everywhere; only the debug bundle route takes it.
  `HoldsSupportKey` tells such a header from an API key, and `CanGrantSupport` admits who may make a grant: a
  signed-in admin of the project.
- `SessionAuthenticator.Projectless` lets the named routes run for a person who names no project. The token of a
  session is verified before the lockout of the address is read, so only refused tokens meet it and count toward it.
- `SessionAuthenticator.Ended(ctx, session)` says whether a session that was admitted before has ended, for a
  stream that outlives its token.
- `SessionVerifier` verifies the token alone with its `SigningKeys`: a `KeySet`, which fetches and caches an
  issuer's signing keys, or a `StaticKey`, the one key the configuration holds.
- `Authorize(ctx, Permissions, Actor, Request)` checks one permission in one project.
- `CanGrant(actor, held, requested)` refuses a grant of anything the caller does not hold.
- `Roles` assigns and removes project roles and edits custom ones. It refuses with
  `ErrLastAdmin` a change that would leave a project with no admin. Removing a member also
  deletes the resource and tag policies they hold in the project.
- `KeepAdmins(ctx, AdminStore, scope, change)` runs a role or member change for a caller who is
  not an admin, and refuses with `ErrAdminOnly` one that ends a member's admin right. `IsAdmin`
  tells who may skip it: a caller who could grant `*`, which the management secret always can.
- `Organizations` builds the store scope of an organization (`Scope`), admits the creation
  and rotation of organization-wide keys (`CanCreateKey`), admits an organization owner who
  grants themselves a project role (`CanSelfGrant`), and admits an action on what belongs to
  the whole organization (`CanManage`: the management secret, an organization key, or an owner
  or admin). The organization key list, the organization cost budgets, and the approval of a
  run an organization budget holds use it for people, and `IsMember` tells a member's refusal
  (`403`) from a stranger's (`404`).
- `StartTargets.CheckEnvironment(ctx, actor, targetType, targetID)` refuses an
  environment-scoped key a `job` or `pipeline` that would run anything outside its
  environment. Event dispatch, event source subscribe, pipeline trigger, and every change to
  a stored pipeline or its canary call it. The other checks are the same rule for what is
  not the stored pipeline:
  - `CheckRunEnvironment(ctx, actor, pipelineID, version)`: one version, for every action on
    a run (retry, replay, approve, skip, force-complete, resume, pause, cancel, compensate)
    and for each version a new canary sends traffic to.
  - `CheckStepsEnvironment(ctx, actor, steps)`: a definition about to be saved.
  - `CheckPipelineRead`, `CheckPipelineRun(ctx, actor, run)`, `CheckPipelineRunRead` and `CheckRunRead` (a run of any kind): the
    routes under a pipeline or a run. A read admits a row pinned to the actor's environment
    whatever it runs; a write also holds the job rule.
  - `CheckPipelineRuns(ctx, scope, actor, runs)` is that check for many runs: an optional
    `StartTargetBatchStore` loads the pipelines, version step sets, jobs and canaries once and
    the same walks run in memory, and a failed batch read falls back to the single-run checks.
- `ProjectPaths.Scope(ctx, actor, action, target)` is the one rule for a request that names
  a project, and returns the store scope of it. A caller names the project it acts in; the
  management secret also names others of that project's organization, and an organization key
  names them for get, settings, usage, and budgets; it deletes only its own. Delete, settings
  changes, budgets, and suspension need a caller bound to no environment. The routes still
  check the permission. Get, delete, suspension, settings, usage meters, and project budgets
  call it.
- `CanReadOrg(actor, orgID)` admits a read across an organization's projects (its project,
  run, and job lists): a key of that organization that is bound to no environment, or the
  management secret. The organization usage and anomaly reads hold the same rule in
  `rest/usage.go`. It does not look at the project a request names: the API refuses, with
  `404`, a management secret whose `X-Project-Id` belongs to another organization.
- `Actor` is the verified caller: its `Kind`, id, project, and grant.
- Errors, matched with `errors.Is`: `ErrUnauthenticated`, `ErrForbidden`, `ErrKeyExpired`,
  `ErrKeyRevoked`, `ErrGraceExpired`, `ErrLockedOut`, `ErrTokenInvalid`, `ErrUnavailable`.
  Each refusal is a `*DeniedError` whose `Reason` is safe to show the caller.

What a caller must know:

- An empty or nil scope list grants nothing. A key with no scopes does not authenticate.
- An actor reaches only `Actor.ProjectID`. Only `KindInternal`, the management secret, is not
  bound to a project, and only it is not limited by `CanGrant`.
- `ErrUnavailable` means the check could not be made. Refuse the request.
- A nil `Actor.Ceiling` or `MachineToken.Scopes` means the token has no scope claim and is not
  limited by one. An empty list is a claim that allows nothing.
- An organization role opens no project. `Authorize` reads project roles only.
- A pipeline or run pinned to another environment is refused. Otherwise it is in the actor's
  environment when it runs at least one job and every job it can run is there: step and
  compensation jobs of every version a start can pick, and of its sub-pipelines. Starting or
  changing a pipeline that runs no job needs a project-wide key.

## Hides

How a credential is hashed and looked up, the order of the lifetime checks, and how a
person's token ceiling, role, and resource policies combine.

## Seams

- `KeyLookup`: the store behind the API key cache in production, a function in tests.
- `SupportGrantLookup`: the store with no cache in production, a function in tests.
- `Lockout`: `ratelimit.AuthLimiter` in production, a fake in tests.
- `Permissions`: the API's cached and uncached role readers in production, a map in tests.
- `RoleStore`: `store.Queries` in production, a refusing fake in tests.
- `OrgStore`: `store.Queries` in production, a membership map in tests.
- `StartTargetStore`: the API's store in production, a fake in tests.
- `ProjectReader`: the API's store in production, a project map in tests.
- `SessionStore`: `store.Queries` in production, a fake in tests.
- `MachineMappingStore`: `store.Queries` in production, a fake in tests.
- `KeySet`'s HTTP client and clock: the API's guarded client in production, a local issuer
  in tests.

## Edges

Imports `domain`, `crypto`, `ratelimit`, and `store`. Imported by `rest` and `approvals`.

## Data

Reads `api_keys`, `canary_deployments`, `jobs`, `oidc_claim_mappings`, `org_former_members`,
`org_members`, `project_member_roles`, `project_roles`, `resource_policies`,
`revoked_sessions`, `support_grants`, `tag_policies`, `pipelines`, and `pipeline_versions` through its
seams.

## How it works

1. Authentication turns a credential into an `Actor`, or a typed refusal.
2. `Authorize` compares the request's project with the actor's.
3. A key, stream token, run token, or machine is checked against its own scopes. A person is
   checked against the token ceiling, then the role, then a resource or tag policy.

## Invariants and gotchas

- A key that stopped working is deleted by the scheduler `domain.APIKeyRetention` later.
  Key and role changes publish their events from database triggers, in the change's
  transaction.

- The hash lookup of an API key or a support key is the one read made before a project is known. The project
  comes from the row, never from the request.
- `KeyAuthenticator.Checked` is a lockout read the caller already made, in a round trip it shared
  with other reads; it replaces the read `Authenticate` would make and is used as that read is.
  `KeyHash` is the hash `Authenticate` looks a key up by, for a caller that reads it earlier.
- The lockout counter is cleared by any correct key, before the scope check. The check reads the
  counter with the lockout (`ratelimit.Check`), so the clear sends nothing when the address has no
  failure on record.
- `ErrTokenInvalid` is the caller's fault and counts toward the lockout. `ErrUnavailable`,
  such as an unreachable key set or a store that could not look the key or the session up, does
  not. A `KeyLookup` says which by returning `store.ErrAPIKeyNotFound` for a key nobody has.
- An admin is a member whose role, or a parent of it, grants `*`. The store counts admins
  before and after each change under a per-project lock, in the change's transaction, and
  `KeepAdmins` lists them under the same lock.

## Testing

Unit tests use fakes at each seam. Scenario ID prefix: `ACC`, and `DBG` for support grants.
`rest/tenant_route_grid_test.go` replays every route with each kind of credential and lists
every way one project's credential reaches another. A route that adds a way across fails it
until the list says so.

## Changing it

An interface change moves with `internal/rest` (`access_bridge.go`, `middleware.go`), this
README, `docs/architecture/security.md`, and the user docs under `apps/docs/guides/`.
