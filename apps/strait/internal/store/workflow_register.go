package store

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
	"strait/internal/domain"
)

var (
	// ErrWorkflowNotFound means the scope has no such workflow, version or endpoint.
	ErrWorkflowNotFound = errors.New("workflow not found")
	// ErrCodeVersionConflict means a code version is registered with another definition.
	ErrCodeVersionConflict = errors.New("the code version is registered with another definition")
	// ErrWorkflowSlug means a registration would create a workflow under a slug that breaks the rule of
	// domain.CheckSlug.
	ErrWorkflowSlug = fmt.Errorf("the slug of a new workflow %w", domain.ErrSlugCharacters)
	// ErrWorkflowTargetLocked means a registration would change the address or the secret of something
	// that exists, and its caller may not.
	ErrWorkflowTargetLocked = errors.New("a change of the address or the secret of an endpoint needs secrets:write")
)

// WorkflowRefusedError says which workflow of a registration was refused.
type WorkflowRefusedError struct {
	Slug string
	Err  error
}

func (e *WorkflowRefusedError) Error() string { return fmt.Sprintf("workflow %q: %v", e.Slug, e.Err) }

func (e *WorkflowRefusedError) Unwrap() error { return e.Err }

// WorkflowRegistration is the workflows of one build and where they run. Its values are checked already.
type WorkflowRegistration struct {
	CodeVersion                   string
	Protocol, SDKName, SDKVersion string
	// Activate makes a code version that is known already the current one again.
	Activate bool
	// URL is the endpoint. It is empty for a worker, which takes calls on Queues.
	URL    string
	Queues []string
	// SigningSecret is the secret the caller named, if any. FreshSecret is used instead for an endpoint that
	// is new and was given none.
	SigningSecret, FreshSecret crypto.Secret
	// MayChangeTargets lets the registration change the address or the secret of something that exists.
	MayChangeTargets bool
	Workflows        []RegisteredDefinition
}

// RegisteredDefinition is one workflow of a registration.
type RegisteredDefinition struct {
	Slug       string
	Definition domain.WorkflowDefinition
	// Hash names the definition: the same hash is the same definition.
	Hash [32]byte
	// VersionGone is the policy to set on the workflow, or empty to keep its own. It is not in Hash.
	VersionGone domain.VersionGonePolicy
}

func (r *WorkflowRegistration) mode() domain.ExecutionMode {
	if r.URL == "" {
		return domain.ExecutionModeWorker
	}
	return domain.ExecutionModeHTTP
}

// RegisteredWorkflow is what a registration did with one workflow.
type RegisteredWorkflow struct {
	Slug, WorkflowID, VersionID string
	// Created reports that the code version is new.
	Created bool
	// Current reports that new runs start on this code version.
	Current bool
	// Moved reports that the version runs at another place than before.
	Moved bool
	// Activated reports that the registration made the version current, or took the workflow out of the archive.
	Activated bool
	// VersionGone is the policy of the workflow after the registration.
	VersionGone domain.VersionGonePolicy
}

// WorkflowsRegistered is the outcome of a registration. Workflows is in the order of the request.
type WorkflowsRegistered struct {
	Workflows []RegisteredWorkflow
	// FreshSecretUsed reports that the endpoint is new and signs with FreshSecret.
	FreshSecretUsed bool
	EndpointID      string
	EndpointCreated bool
	SecretRotated   bool
}

// RegisterWorkflows stores a registration: all of it, or nothing and an error.
//
// A code version that is new becomes the current one. One that is known must have the same definition, and
// only Activate makes it current, so an instance of an old build that starts again takes nothing back. Where
// a known version runs may change, and the last registration decides.
//
// Registrations of one workflow wait for each other. All of them lock workflows by slug first and the
// endpoint after, so none waits in a circle.
func (q *Queries) RegisterWorkflows(ctx context.Context, scope TenantScope, reg *WorkflowRegistration) (WorkflowsRegistered, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RegisterWorkflows")
	defer span.End()

	// Most registrations repeat a known one, as an instance or a worker starts. They write nothing and
	// lock nothing.
	known, complete, err := q.GetRegisteredWorkflows(ctx, scope, reg)
	if err != nil {
		return WorkflowsRegistered{}, err
	}
	if complete {
		q.releaseHeldAfterRegistration(ctx, registrationProject(scope), known.Workflows)
		return known, nil
	}

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowsRegistered{}, fmt.Errorf("register workflows: %w", err)
	}
	var out WorkflowsRegistered
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		out, err = tq.registerWorkflowsTx(ctx, projectID, environmentID, reg)
		return err
	})
	if err != nil {
		return WorkflowsRegistered{}, fmt.Errorf("register workflows: %w", err)
	}
	q.releaseHeldAfterRegistration(ctx, registrationProject(scope), out.Workflows)
	return out, nil
}

// registrationProject is the project of a registration, as a scope of the project alone: a held run is found by
// its version, whatever its environment.
func registrationProject(scope TenantScope) ProjectScope {
	return ProjectScope{projectID: scope.ProjectID()}
}

// releaseHeldAfterRegistration queues the runs that the hold policy paused because their code version was gone,
// for each version the registration names: the version answers again. For a workflow whose policy is move_on after
// the registration it queues every held run of the workflow, whatever its version: a change from hold to move_on
// releases the runs the old policy held, and they move on at their next call. It runs after the registration
// committed and does not fail it, since the answer may carry a signing secret that is shown once; a release that
// fails is logged, and the next registration, which repeats this one, releases the runs.
func (q *Queries) releaseHeldAfterRegistration(ctx context.Context, project ProjectScope, workflows []RegisteredWorkflow) {
	for i := range workflows {
		w := &workflows[i]
		switch {
		case w.VersionGone == domain.VersionGoneMoveOn && w.WorkflowID != "":
			if _, err := q.ReleaseHeldRunsOfWorkflow(ctx, project, w.WorkflowID); err != nil {
				slog.WarnContext(ctx, "release held runs of workflow", "workflow_id", w.WorkflowID, "error", err)
			}
		case w.VersionID != "":
			if _, err := q.ReleaseHeldWorkflowRuns(ctx, project, w.VersionID); err != nil {
				slog.WarnContext(ctx, "release held workflow runs", "version_id", w.VersionID, "error", err)
			}
		}
	}
}

// GetRegisteredWorkflows reads what Strait knows of a registration. Each entry of Workflows has a
// VersionID when the code version is registered with the definition of the registration. complete reports
// that registering it would change nothing.
func (q *Queries) GetRegisteredWorkflows(ctx context.Context, scope TenantScope, reg *WorkflowRegistration) (out WorkflowsRegistered, complete bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRegisteredWorkflows")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return WorkflowsRegistered{}, false, fmt.Errorf("read registered workflows: %w", err)
	}
	stored, err := q.getStoredRegistrations(ctx, projectID, environmentID, reg)
	if err != nil {
		return WorkflowsRegistered{}, false, err
	}
	out, complete = matchStoredRegistrations(reg, stored)
	if !complete || reg.URL == "" {
		return out, complete, nil
	}
	endpoint, err := q.getWorkflowEndpoint(ctx, projectID, environmentID, reg.URL, "")
	if err != nil {
		return WorkflowsRegistered{}, false, err
	}
	signs, err := hasWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, endpoint, reg.SigningSecret)
	if err != nil {
		return WorkflowsRegistered{}, false, err
	}
	out.EndpointID = endpoint.id
	return out, signs, nil
}

// matchStoredRegistrations fills what is known of each workflow of reg. complete reports that every
// one is registered with its definition, where the registration would leave it.
func matchStoredRegistrations(reg *WorkflowRegistration, stored []storedRegistration) (WorkflowsRegistered, bool) {
	out := WorkflowsRegistered{Workflows: make([]RegisteredWorkflow, len(reg.Workflows))}
	complete := true
	for i := range reg.Workflows {
		w, s := &reg.Workflows[i], &stored[i]
		out.Workflows[i].Slug = w.Slug
		if s.versionID == "" || [32]byte(s.hash) != w.Hash {
			complete = false
			continue
		}
		out.Workflows[i] = RegisteredWorkflow{
			Slug: w.Slug, WorkflowID: s.workflowID, VersionID: s.versionID, Current: s.versionID == s.currentID,
			VersionGone: s.versionGone,
		}
		if s.moves(reg) || (reg.Activate && (s.versionID != s.currentID || s.archived)) || effectivePolicy(w, s) != s.versionGone {
			complete = false
		}
	}
	return out, complete
}

// storedRegistration is what the database has for one workflow of a registration. The ids are empty for
// what does not exist.
type storedRegistration struct {
	workflowID, currentID  string
	archived               bool
	versionGone            domain.VersionGonePolicy
	versionID              string
	hash                   []byte
	mode, currentMode      domain.ExecutionMode
	url, currentURL, queue string
}

// moves reports whether the registration changes where the known version runs.
func (s *storedRegistration) moves(reg *WorkflowRegistration) bool {
	if s.mode != reg.mode() || s.url != reg.URL {
		return true
	}
	return reg.URL == "" && len(reg.Queues) > 0 && !slices.Contains(reg.Queues, s.queue)
}

// changesAddress reports whether the registration makes a workflow that exists run at another address.
func (s *storedRegistration) changesAddress(reg *WorkflowRegistration) bool {
	if s.versionID != "" {
		return s.mode != reg.mode() || s.url != reg.URL
	}
	return s.currentID != "" && (s.currentMode != reg.mode() || s.currentURL != reg.URL)
}

func (q *Queries) getStoredRegistrations(ctx context.Context, projectID, environmentID string, reg *WorkflowRegistration) ([]storedRegistration, error) {
	slugs := make([]string, len(reg.Workflows))
	for i := range reg.Workflows {
		slugs[i] = reg.Workflows[i].Slug
	}
	args := sqlArgs{projectID, slugs, reg.CodeVersion}
	rows, err := q.db.Query(ctx, `
		SELECT a.ord, w.id::text, COALESCE(w.current_version_id::text, ''), w.archived_at IS NOT NULL, w.version_gone_policy,
			COALESCE(v.id::text, ''), v.definition_hash, COALESCE(v.dispatch_mode, ''), COALESCE(e.url, ''), COALESCE(v.queue_name, ''),
			COALESCE(c.dispatch_mode, ''), COALESCE(ce.url, '')
		FROM unnest($2::text[]) WITH ORDINALITY AS a(slug, ord)
		JOIN workflows w ON w.project_id = $1 AND w.slug = a.slug AND `+exactEnvironment(&args, "w.environment_id", environmentID)+`
		LEFT JOIN workflow_versions v ON v.workflow_id = w.id AND v.code_version = $3
		LEFT JOIN workflow_endpoints e ON e.project_id = v.project_id AND e.id = v.endpoint_id
		LEFT JOIN workflow_versions c ON c.workflow_id = w.id AND c.id = w.current_version_id
		LEFT JOIN workflow_endpoints ce ON ce.project_id = c.project_id AND ce.id = c.endpoint_id`, args...)
	if err != nil {
		return nil, fmt.Errorf("read registered workflows: %w", err)
	}
	defer rows.Close()
	stored := make([]storedRegistration, len(slugs))
	for rows.Next() {
		var ord int
		var s storedRegistration
		if err := rows.Scan(&ord, &s.workflowID, &s.currentID, &s.archived, &s.versionGone, &s.versionID, &s.hash, &s.mode, &s.url, &s.queue,
			&s.currentMode, &s.currentURL); err != nil {
			return nil, fmt.Errorf("read registered workflows: %w", err)
		}
		stored[ord-1] = s
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read registered workflows: %w", err)
	}
	return stored, nil
}

// exactEnvironment matches the rows of one environment, and those of no environment for "". An index on
// the column serves both.
func exactEnvironment(args *sqlArgs, column, environmentID string) string {
	if environmentID == "" {
		return column + " IS NULL"
	}
	return column + " = " + args.add(environmentID)
}

func (q *Queries) registerWorkflowsTx(ctx context.Context, projectID, environmentID string, reg *WorkflowRegistration) (WorkflowsRegistered, error) {
	if err := q.lockWorkflowsForRegistration(ctx, projectID, environmentID, reg); err != nil {
		return WorkflowsRegistered{}, err
	}
	// Read again under the locks: an earlier registration may have committed while this one waited.
	stored, err := q.getStoredRegistrations(ctx, projectID, environmentID, reg)
	if err != nil {
		return WorkflowsRegistered{}, err
	}
	if err := refuseStoredRegistrations(reg, stored); err != nil {
		return WorkflowsRegistered{}, err
	}

	out := &WorkflowsRegistered{Workflows: make([]RegisteredWorkflow, len(reg.Workflows))}
	if reg.URL != "" {
		if err := q.registerWorkflowEndpoint(ctx, projectID, environmentID, reg, out); err != nil {
			return WorkflowsRegistered{}, err
		}
	}
	if err := q.insertWorkflowVersions(ctx, projectID, environmentID, reg, stored, out); err != nil {
		return WorkflowsRegistered{}, err
	}
	if err := q.moveWorkflowVersions(ctx, projectID, reg, out); err != nil {
		return WorkflowsRegistered{}, err
	}
	if err := q.setCurrentWorkflowVersions(ctx, projectID, out); err != nil {
		return WorkflowsRegistered{}, err
	}
	if err := q.setWorkflowPolicies(ctx, projectID, reg, stored, out); err != nil {
		return WorkflowsRegistered{}, err
	}
	return *out, nil
}

// setWorkflowPolicies sets the version-gone policy each workflow of the registration names, where it differs,
// and fills the policy of every entry of out. A run reads the policy when its version is found gone, so the
// change holds for the runs that are open as well as the new ones.
func (q *Queries) setWorkflowPolicies(ctx context.Context, projectID string, reg *WorkflowRegistration, stored []storedRegistration, out *WorkflowsRegistered) error {
	var workflows, policies []string
	for i := range reg.Workflows {
		policy := effectivePolicy(&reg.Workflows[i], &stored[i])
		out.Workflows[i].VersionGone = policy
		if policy != stored[i].versionGone {
			workflows, policies = append(workflows, stored[i].workflowID), append(policies, string(policy))
		}
	}
	if len(workflows) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, `UPDATE workflows w
		SET version_gone_policy = a.policy, updated_at = now()
		FROM unnest($2::uuid[], $3::text[]) AS a(workflow_id, policy)
		WHERE w.project_id = $1 AND w.id = a.workflow_id`, projectID, workflows, policies); err != nil {
		return fmt.Errorf("set version gone policies: %w", err)
	}
	return nil
}

// effectivePolicy is the policy a workflow has after a registration: the one it names, else its own.
func effectivePolicy(w *RegisteredDefinition, s *storedRegistration) domain.VersionGonePolicy {
	if w.VersionGone != "" {
		return w.VersionGone
	}
	return s.versionGone
}

// refuseStoredRegistrations returns the refusal of the first workflow of reg that the stored rows do not
// allow: a workflow no lock created, another definition under a known code version, or a change of address
// by a caller that may not make one.
func refuseStoredRegistrations(reg *WorkflowRegistration, stored []storedRegistration) error {
	for i := range reg.Workflows {
		w, s := &reg.Workflows[i], &stored[i]
		switch {
		case s.workflowID == "":
			return &WorkflowRefusedError{Slug: w.Slug, Err: ErrWorkflowNotFound}
		case s.versionID != "" && [32]byte(s.hash) != w.Hash:
			return &WorkflowRefusedError{Slug: w.Slug, Err: ErrCodeVersionConflict}
		case !reg.MayChangeTargets && s.changesAddress(reg):
			return &WorkflowRefusedError{Slug: w.Slug, Err: ErrWorkflowTargetLocked}
		}
	}
	return nil
}

// lockWorkflowsForRegistration creates the workflows that are missing and locks them all, in the order of
// their slugs.
func (q *Queries) lockWorkflowsForRegistration(ctx context.Context, projectID, environmentID string, reg *WorkflowRegistration) error {
	// Held to the end, so a delete of the project cannot commit between the check and the rows.
	var deleted bool
	err := q.db.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM projects WHERE id = $1 FOR KEY SHARE`, projectID).Scan(&deleted)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lock the project: %w", err)
	}
	if deleted {
		return ErrProjectDeleted
	}
	slugs := make([]string, len(reg.Workflows))
	for i := range reg.Workflows {
		slugs[i] = reg.Workflows[i].Slug
	}
	slices.Sort(slugs)
	rows, err := q.db.Query(ctx, `
		INSERT INTO workflows (project_id, environment_id, slug)
		SELECT $1, $2, a.slug FROM unnest($3::text[]) WITH ORDINALITY AS a(slug, ord) ORDER BY a.ord
		ON CONFLICT (project_id, environment_id, slug) DO NOTHING
		RETURNING slug`,
		projectID, nilIfEmptyString(environmentID), slugs)
	if err != nil {
		return fmt.Errorf("create workflows: %w", err)
	}
	created, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("create workflows: %w", err)
	}
	if err := checkCreatedWorkflowSlugs(reg, created); err != nil {
		return err
	}
	args := sqlArgs{projectID, slugs}
	if _, err := q.db.Exec(ctx, `SELECT 1 FROM workflows
		WHERE project_id = $1 AND slug = ANY($2::text[]) AND `+exactEnvironment(&args, "environment_id", environmentID)+`
		ORDER BY slug COLLATE "C" FOR NO KEY UPDATE`, args...); err != nil {
		return fmt.Errorf("lock workflows: %w", err)
	}
	return nil
}

// checkCreatedWorkflowSlugs refuses a registration that would create a workflow under a slug no new one may have.
// Only the insert knows which are new, and the refusal takes it back. One that is stored under an older slug goes
// on registering.
func checkCreatedWorkflowSlugs(reg *WorkflowRegistration, created []string) error {
	for i := range reg.Workflows {
		slug := reg.Workflows[i].Slug
		if !slices.Contains(created, slug) {
			continue
		}
		if err := domain.CheckSlug(slug, domain.MaxWorkflowSlugLength); err != nil {
			return &WorkflowRefusedError{Slug: slug, Err: ErrWorkflowSlug}
		}
	}
	return nil
}

type workflowEndpointRow struct {
	id, secret, previous string
}

// getWorkflowEndpoint returns the endpoint of an address, or a row with no id. lock is the lock it takes.
func (q *Queries) getWorkflowEndpoint(ctx context.Context, projectID, environmentID, url, lock string) (workflowEndpointRow, error) {
	args := sqlArgs{projectID, url}
	var e workflowEndpointRow
	err := q.db.QueryRow(ctx, `SELECT id::text, signing_secret, COALESCE(previous_signing_secret, '') FROM workflow_endpoints
		WHERE project_id = $1 AND url = $2 AND `+exactEnvironment(&args, "environment_id", environmentID)+lock, args...,
	).Scan(&e.id, &e.secret, &e.previous)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return workflowEndpointRow{}, fmt.Errorf("read workflow endpoint: %w", err)
	}
	return e, nil
}

// hasWorkflowSecret reports whether the endpoint needs no new secret for a registration that named this
// one. The previous secret counts however long ago the rotation was: an instance of an old build must not
// rotate it back.
func hasWorkflowSecret(applicationKeys []string, projectID string, e workflowEndpointRow, named crypto.Secret) (bool, error) {
	if e.id == "" {
		return false, nil
	}
	if named.Len() == 0 {
		return true, nil
	}
	want := named.Reveal()
	defer clear(want)
	for _, stored := range []string{e.secret, e.previous} {
		if stored == "" {
			continue
		}
		secret, err := decryptWorkflowSecret(applicationKeys, projectID, stored)
		if err != nil {
			return false, err
		}
		have := secret.Reveal()
		same := subtle.ConstantTimeCompare(have, want) == 1
		clear(have)
		if same {
			return true, nil
		}
	}
	return false, nil
}

func (q *Queries) registerWorkflowEndpoint(ctx context.Context, projectID, environmentID string, reg *WorkflowRegistration, out *WorkflowsRegistered) error {
	secret := reg.SigningSecret
	if secret.Len() == 0 {
		secret = reg.FreshSecret
	}
	if secret.Len() == 0 {
		return errors.New("register workflow endpoint: no signing secret")
	}
	encrypted, err := encryptWorkflowSecret(q.secretEncryptionKey, projectID, secret)
	if err != nil {
		return err
	}
	err = q.db.QueryRow(ctx, `INSERT INTO workflow_endpoints (project_id, environment_id, url, signing_secret)
		VALUES ($1, $2, $3, $4) ON CONFLICT (project_id, environment_id, url) DO NOTHING RETURNING id::text`,
		projectID, nilIfEmptyString(environmentID), reg.URL, encrypted).Scan(&out.EndpointID)
	if err == nil {
		out.EndpointCreated, out.FreshSecretUsed = true, reg.SigningSecret.Len() == 0
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("create workflow endpoint: %w", err)
	}

	endpoint, err := q.getWorkflowEndpoint(ctx, projectID, environmentID, reg.URL, " FOR NO KEY UPDATE")
	if err != nil {
		return err
	}
	out.EndpointID = endpoint.id
	signs, err := hasWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, endpoint, reg.SigningSecret)
	if err != nil || signs {
		return err
	}
	if !reg.MayChangeTargets {
		return ErrWorkflowTargetLocked
	}
	if _, err := q.db.Exec(ctx, `UPDATE workflow_endpoints
		SET previous_signing_secret = signing_secret, previous_secret_expires_at = now() + $3::bigint * interval '1 second',
			signing_secret = $4, rotated_at = now(), updated_at = now()
		WHERE project_id = $1 AND id = $2`,
		projectID, endpoint.id, int64(domain.WorkflowSecretOverlap/time.Second), encrypted); err != nil {
		return fmt.Errorf("rotate workflow secret: %w", err)
	}
	out.SecretRotated = true
	return nil
}

// registeredQueue is the queue a version of the registration takes calls on, when it has none yet.
func (r *WorkflowRegistration) registeredQueue() string {
	if r.URL != "" || len(r.Queues) == 0 {
		return defaultJobQueueName
	}
	return r.Queues[0]
}

// insertWorkflowVersions creates the code versions that are new, and fills out for all of them.
func (q *Queries) insertWorkflowVersions(ctx context.Context, projectID, environmentID string, reg *WorkflowRegistration, stored []storedRegistration, out *WorkflowsRegistered) error {
	var fresh workflowVersionColumns
	byWorkflow := make(map[string]int, len(stored))
	for i := range reg.Workflows {
		w, s := &reg.Workflows[i], &stored[i]
		byWorkflow[s.workflowID] = i
		out.Workflows[i] = RegisteredWorkflow{Slug: w.Slug, WorkflowID: s.workflowID, VersionID: s.versionID}
		if s.versionID == "" {
			fresh.add(s.workflowID, w)
			out.Workflows[i].Created, out.Workflows[i].Activated = true, true
		} else {
			out.Workflows[i].Moved = s.moves(reg)
			out.Workflows[i].Activated = reg.Activate && (s.versionID != s.currentID || s.archived)
		}
		out.Workflows[i].Current = out.Workflows[i].Activated || s.versionID == s.currentID
	}
	if len(fresh.workflowID) == 0 {
		return nil
	}
	rows, err := q.db.Query(ctx, `
		INSERT INTO workflow_versions (project_id, environment_id, workflow_id, code_version, dispatch_mode, endpoint_id, queue_name,
			protocol_version, sdk_name, sdk_version, definition_hash, name, description, input_schema, retry, max_attempts,
			budget_ms, timeout_ms, run_timeout_ms)
		SELECT $1, $2, d.workflow_id, $3, $4, $5, $6, $7, $8, $9, d.hash, d.name, d.description, d.input_schema::json, d.retry::json,
			d.max_attempts, NULLIF(d.budget_ms, 0), NULLIF(d.timeout_ms, 0), NULLIF(d.run_timeout_ms, 0)
		FROM unnest($10::uuid[], $11::bytea[], $12::text[], $13::text[], $14::text[], $15::text[], $16::int[], $17::bigint[], $18::bigint[], $19::bigint[])
			AS d(workflow_id, hash, name, description, input_schema, retry, max_attempts, budget_ms, timeout_ms, run_timeout_ms)
		RETURNING workflow_id::text, id::text`,
		projectID, nilIfEmptyString(environmentID), reg.CodeVersion, string(reg.mode()), nilIfEmptyString(out.EndpointID), reg.registeredQueue(),
		reg.Protocol, nilIfEmptyString(reg.SDKName), nilIfEmptyString(reg.SDKVersion),
		fresh.workflowID, fresh.hash, fresh.name, fresh.description, fresh.inputSchema, fresh.retry, fresh.maxAttempts,
		fresh.budgetMS, fresh.timeoutMS, fresh.runTimeoutMS)
	if err != nil {
		return fmt.Errorf("create workflow versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var workflowID, versionID string
		if err := rows.Scan(&workflowID, &versionID); err != nil {
			return fmt.Errorf("create workflow versions: %w", err)
		}
		out.Workflows[byWorkflow[workflowID]].VersionID = versionID
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("create workflow versions: %w", err)
	}
	return nil
}

type workflowVersionColumns struct {
	workflowID                        []string
	hash                              [][]byte
	name, description                 []string
	inputSchema, retry                []*string
	maxAttempts                       []int
	budgetMS, timeoutMS, runTimeoutMS []int64
}

func (c *workflowVersionColumns) add(workflowID string, w *RegisteredDefinition) {
	d := &w.Definition
	c.workflowID = append(c.workflowID, workflowID)
	c.hash = append(c.hash, w.Hash[:])
	c.name, c.description = append(c.name, d.Name), append(c.description, d.Description)
	c.inputSchema, c.retry = append(c.inputSchema, jsonTextOrNull(d.InputSchema)), append(c.retry, jsonTextOrNull(d.Retry))
	c.maxAttempts = append(c.maxAttempts, d.MaxAttempts)
	c.budgetMS = append(c.budgetMS, d.Budget.Milliseconds())
	c.timeoutMS = append(c.timeoutMS, d.Timeout.Milliseconds())
	c.runTimeoutMS = append(c.runTimeoutMS, d.RunTimeout.Milliseconds())
}

func jsonTextOrNull(raw []byte) *string {
	if len(raw) == 0 {
		return nil
	}
	text := string(raw)
	return &text
}

// moveWorkflowVersions points the known versions at the place the registration names.
func (q *Queries) moveWorkflowVersions(ctx context.Context, projectID string, reg *WorkflowRegistration, out *WorkflowsRegistered) error {
	var moved []string
	for i := range out.Workflows {
		if out.Workflows[i].Moved {
			moved = append(moved, out.Workflows[i].VersionID)
		}
	}
	if len(moved) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, `UPDATE workflow_versions
		SET dispatch_mode = $3, endpoint_id = $4, queue_name = $5, protocol_version = $6, sdk_name = $7, sdk_version = $8,
			target_changed_at = now()
		WHERE project_id = $1 AND id = ANY($2::uuid[])`,
		projectID, moved, string(reg.mode()), nilIfEmptyString(out.EndpointID), reg.registeredQueue(), reg.Protocol,
		nilIfEmptyString(reg.SDKName), nilIfEmptyString(reg.SDKVersion)); err != nil {
		return fmt.Errorf("move workflow versions: %w", err)
	}
	return nil
}

// setCurrentWorkflowVersions makes new runs start on the versions the registration activated. It takes an
// archived workflow back: its code was deployed again.
func (q *Queries) setCurrentWorkflowVersions(ctx context.Context, projectID string, out *WorkflowsRegistered) error {
	var workflows, versions []string
	for i := range out.Workflows {
		if out.Workflows[i].Activated {
			workflows, versions = append(workflows, out.Workflows[i].WorkflowID), append(versions, out.Workflows[i].VersionID)
		}
	}
	if len(workflows) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, `UPDATE workflows w
		SET current_version_id = a.version_id, archived_at = NULL, updated_at = now()
		FROM unnest($2::uuid[], $3::uuid[]) AS a(workflow_id, version_id)
		WHERE w.project_id = $1 AND w.id = a.workflow_id`, projectID, workflows, versions); err != nil {
		return fmt.Errorf("set current workflow versions: %w", err)
	}
	return nil
}
