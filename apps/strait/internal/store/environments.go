package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
	"strait/internal/dbscan"
	"strait/internal/domain"
)

// maxEnvironmentDepth is the longest inheritance chain, the environment itself
// included.
const maxEnvironmentDepth = 10

var (
	// ErrStandardEnvironment is returned when attempting to delete a standard
	// environment.
	ErrStandardEnvironment = errors.New("cannot modify standard environment")
	// ErrEnvironmentParentCycle means a parent would make an environment
	// inherit from itself.
	ErrEnvironmentParentCycle = errors.New("environment cannot inherit from itself")
	// ErrEnvironmentParentDepth means an inheritance chain would be too long.
	ErrEnvironmentParentDepth = errors.New("environment inheritance is too deep")
	// ErrEnvironmentParentNotFound means the parent is not an environment of
	// the same project.
	ErrEnvironmentParentNotFound = errors.New("parent environment not found")
	// ErrEnvironmentHasChildren means other environments inherit from the one
	// being deleted.
	ErrEnvironmentHasChildren = errors.New("environment has child environments")
	// ErrEnvironmentInUse means jobs still run in the environment being
	// deleted.
	ErrEnvironmentInUse = errors.New("environment is in use")
)

// environmentColumns name the variables but never read their values.
const environmentColumns = `id::text, project_id::text, name, slug, parent_environment_id::text, is_standard,
	archived_at, COALESCE(kms_key_arn, ''), created_at, updated_at,
	ARRAY(SELECT s.name FROM secrets s
	      WHERE s.environment_id = environments.id AND s.scope_kind = 'environment'
	      ORDER BY s.name)`

// CreateEnvironment adds an environment to the scope's project. A caller bound
// to one environment cannot make another, so it takes a ProjectScope.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One insert with the checks and defaults of its columns.
func (q *Queries) CreateEnvironment(ctx context.Context, scope ProjectScope, env *domain.Environment) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEnvironment")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create environment: %w", err)
	}
	if err := scope.Stamp(&env.ProjectID); err != nil {
		return fmt.Errorf("create environment: %w", err)
	}
	if err := q.requireWritableProject(ctx, projectID); err != nil {
		return fmt.Errorf("create environment: %w", err)
	}

	if env.ID == "" {
		env.ID = domain.NewIDString()
	}
	// Sealed before the transaction, so no transaction waits on a key store.
	variables, err := q.sealVariables(ctx, projectID, env)
	if err != nil {
		return fmt.Errorf("create environment: %w", err)
	}
	insert := func(ctx context.Context, q *Queries) error {
		if env.ParentID != "" {
			if err := q.checkEnvironmentParent(ctx, projectID, env.ID, env.ParentID); err != nil {
				return err
			}
		}
		err := q.db.QueryRow(ctx, `
			INSERT INTO environments (id, project_id, name, slug, parent_environment_id, is_standard, kms_key_arn)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			RETURNING created_at, updated_at`,
			env.ID, env.ProjectID, env.Name, env.Slug, dbscan.NilIfEmptyString(env.ParentID),
			env.IsStandard, dbscan.NilIfEmptyString(env.KMSKeyARN),
		).Scan(&env.CreatedAt, &env.UpdatedAt)
		if err != nil {
			if violatesUnique(err, environmentSlugIndex) {
				return refusedAs(ErrEnvironmentSlugTaken, err)
			}
			return err
		}
		return q.writeVariables(ctx, projectID, env.ID, variables)
	}

	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		if env.ParentID == "" && len(env.Variables) == 0 {
			return insert(ctx, q)
		}
		return q.atomically(ctx, insert)
	})
	if err != nil {
		return fmt.Errorf("create environment: %w", err)
	}
	if env.Variables != nil {
		env.VariableKeys = sortedKeys(env.Variables)
	}
	return nil
}

// atomically runs fn in one transaction, or on the current handle when it
// cannot begin one.
func (q *Queries) atomically(ctx context.Context, fn func(ctx context.Context, q *Queries) error) error {
	if _, ok := q.db.(TxBeginner); !ok {
		return fn(ctx, q)
	}
	return q.RunInTx(ctx, fn)
}

func (q *Queries) lockEnvironmentTree(ctx context.Context, projectID string) error {
	if _, err := q.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "environment_tree:"+projectID); err != nil {
		return fmt.Errorf("lock environment tree: %w", err)
	}
	return nil
}

// checkEnvironmentParent refuses a parent outside the project, a cycle, and a
// chain longer than maxEnvironmentDepth. It locks the project's environment
// tree until the transaction ends, so two changes cannot close a cycle between
// them.
func (q *Queries) checkEnvironmentParent(ctx context.Context, projectID, id, parentID string) error {
	if parentID == id {
		return ErrEnvironmentParentCycle
	}
	if err := q.lockEnvironmentTree(ctx, projectID); err != nil {
		return err
	}
	var ancestors, height int
	var cycle bool
	err := q.db.QueryRow(ctx, `
		WITH RECURSIVE up AS (
			SELECT id, parent_environment_id, 1 AS depth
			FROM environments
			WHERE id = $2 AND project_id = $1
			UNION ALL
			SELECT e.id, e.parent_environment_id, up.depth + 1
			FROM environments e
			JOIN up ON e.id = up.parent_environment_id
			WHERE e.project_id = $1 AND up.depth <= $4
		), down AS (
			SELECT id, 1 AS depth
			FROM environments
			WHERE id = $3 AND project_id = $1
			UNION ALL
			SELECT e.id, down.depth + 1
			FROM environments e
			JOIN down ON e.parent_environment_id = down.id
			WHERE e.project_id = $1 AND down.depth <= $4
		)
		SELECT
			(SELECT count(*) FROM up),
			COALESCE((SELECT max(depth) FROM down), 1),
			EXISTS (SELECT 1 FROM up WHERE id = $3)`,
		projectID, parentID, id, maxEnvironmentDepth,
	).Scan(&ancestors, &height, &cycle)
	if err != nil {
		return fmt.Errorf("check environment parent: %w", err)
	}
	switch {
	case ancestors == 0:
		return ErrEnvironmentParentNotFound
	case cycle:
		return ErrEnvironmentParentCycle
	case ancestors+height > maxEnvironmentDepth:
		return ErrEnvironmentParentDepth
	}
	return nil
}

func sortedKeys(m map[string]string) []string {
	return slices.Sorted(maps.Keys(m))
}

type sealedVariable struct {
	name       string
	envelope   []byte
	keyVersion string
}

// sealVariables seals env's variables under the KMS key env is being written
// with.
func (q *Queries) sealVariables(ctx context.Context, projectID string, env *domain.Environment) ([]sealedVariable, error) {
	scope := crypto.KeyScope{ProjectID: projectID, EnvironmentID: env.ID, KeyID: env.KMSKeyARN}
	sealed := make([]sealedVariable, 0, len(env.Variables))
	for _, name := range sortedKeys(env.Variables) {
		envelope, keyVersion, err := q.sealUnder(ctx, scope, crypto.NewSecretString(env.Variables[name]))
		if err != nil {
			return nil, fmt.Errorf("variable %s: %w", name, err)
		}
		sealed = append(sealed, sealedVariable{name: name, envelope: envelope, keyVersion: keyVersion})
	}
	return sealed, nil
}

func (q *Queries) writeVariables(ctx context.Context, projectID, environmentID string, variables []sealedVariable) error {
	q = q.boundTo(projectID)
	for _, v := range variables {
		if _, err := q.db.Exec(ctx, `
			INSERT INTO secrets (id, project_id, environment_id, scope_kind, name, value_sealed, key_version)
			VALUES ($1, $2, $3, 'environment', $4, $5, $6)
			ON CONFLICT ON CONSTRAINT secrets_scope_name_key DO UPDATE SET
				value_sealed = EXCLUDED.value_sealed,
				key_version = EXCLUDED.key_version,
				rotated_at = NOW(),
				updated_at = NOW()`,
			domain.NewIDString(), projectID, environmentID, v.name, v.envelope, v.keyVersion,
		); err != nil {
			return fmt.Errorf("write variable %s: %w", v.name, err)
		}
	}
	return nil
}

// CreateEnvironmentWithOrgLimit serializes org-wide environment quota
// enforcement with row creation.
func (q *Queries) CreateEnvironmentWithOrgLimit(ctx context.Context, scope ProjectScope, env *domain.Environment, orgID string, maxEnvironments int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEnvironmentWithOrgLimit")
	defer span.End()

	// Refused before the quota lock and count, so a bad scope sends nothing.
	if _, _, err := bindScope(scope); err != nil {
		return fmt.Errorf("create environment: %w", err)
	}
	if err := checkStamp(keyProjectID, env.ProjectID, scope.ProjectID()); err != nil {
		return fmt.Errorf("create environment: %w", err)
	}

	if maxEnvironments < 0 || orgID == "" {
		return q.CreateEnvironment(ctx, scope, env)
	}

	if _, ok := TxFromContext(ctx); ok {
		return q.createEnvironmentWithOrgLimitLocked(ctx, scope, env, orgID, maxEnvironments)
	}
	if _, ok := q.db.(pgx.Tx); ok {
		return q.createEnvironmentWithOrgLimitLocked(ctx, scope, env, orgID, maxEnvironments)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return q.createEnvironmentWithOrgLimitLocked(ctx, scope, env, orgID, maxEnvironments)
	}

	return q.withTx(ctx, func(txq *Queries) error {
		return txq.createEnvironmentWithOrgLimitLocked(ctx, scope, env, orgID, maxEnvironments)
	})
}

func (q *Queries) createEnvironmentWithOrgLimitLocked(ctx context.Context, scope ProjectScope, env *domain.Environment, orgID string, maxEnvironments int) error {
	if err := q.ShareProjectConfig(ctx, scope); err != nil {
		return err
	}
	if err := q.acquirePlanLimitLock(ctx, "environment_limit:"+orgID); err != nil {
		return err
	}

	count, err := q.CountEnvironmentsByOrg(ctx, orgID)
	if err != nil {
		return fmt.Errorf("count environments before create: %w", err)
	}
	if count >= maxEnvironments {
		return ErrEnvironmentLimitExceeded
	}

	return q.CreateEnvironment(ctx, scope, env)
}

// environmentInScope is the filter every environment statement carries: the
// scope's project ($2), and for an environment-bound scope only that
// environment's own row ($3).
func environmentInScope() string {
	return `project_id = $2
		  AND ($3::text = '' OR id = NULLIF($3::text, '')::uuid)
		  AND ` + liveProject("$2")
}

// GetEnvironment returns an environment with the names of its own variables.
func (q *Queries) GetEnvironment(ctx context.Context, scope TenantScope, id string) (*domain.Environment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEnvironment")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get environment: %w", err)
	}

	query := `SELECT ` + environmentColumns + ` FROM environments WHERE id = $1 AND ` + environmentInScope()
	env, err := scanEnvironment(q.db.QueryRow(ctx, query, id, projectID, environmentID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrEnvironmentNotFound
		}
		return nil, fmt.Errorf("get environment: %w", err)
	}

	return env, nil
}

// ListEnvironments lists a project's environments, newest first.
func (q *Queries) ListEnvironments(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Environment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEnvironments")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list environments: %w", err)
	}

	query := `
		SELECT ` + environmentColumns + `
		FROM environments
		WHERE project_id = $1
		  AND ($2::text = '' OR id = NULLIF($2::text, '')::uuid)
		  AND ` + liveProject("$1")

	args := sqlArgs{projectID, environmentID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list environments: %w", err)
	}
	defer rows.Close()

	envs := make([]domain.Environment, 0, limit)
	for rows.Next() {
		env, scanErr := scanEnvironment(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list environments scan: %w", scanErr)
		}
		envs = append(envs, *env)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list environments rows: %w", err)
	}

	return envs, nil
}

// UpdateEnvironment writes env's name, slug, parent, and key ARN. A non-nil
// env.Variables replaces the environment's variables; nil leaves them. It
// returns ErrRowChanged when the row was changed after env was read.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One write of the row and, when given, of its variables.
func (q *Queries) UpdateEnvironment(ctx context.Context, scope TenantScope, env *domain.Environment) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEnvironment")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update environment: %w", err)
	}
	if err := checkStamp(keyProjectID, env.ProjectID, projectID); err != nil {
		return fmt.Errorf("update environment: %w", err)
	}
	// Sealed before the transaction, as in CreateEnvironment. The update below
	// still refuses an environment the scope cannot reach.
	variables, err := q.sealVariables(ctx, projectID, env)
	if err != nil {
		return fmt.Errorf("update environment: %w", err)
	}

	update := func(ctx context.Context, q *Queries) error {
		if env.ParentID != "" {
			if err := q.checkEnvironmentParent(ctx, projectID, env.ID, env.ParentID); err != nil {
				return err
			}
		}
		err := q.db.QueryRow(ctx, `
			UPDATE environments
			SET name = $4,
			    slug = $5,
			    parent_environment_id = $6,
			    kms_key_arn = $7,
			    updated_at = NOW()
			WHERE id = $1 AND `+environmentInScope()+` AND updated_at = $8
			RETURNING updated_at`,
			env.ID, projectID, environmentID, env.Name, env.Slug,
			dbscan.NilIfEmptyString(env.ParentID), dbscan.NilIfEmptyString(env.KMSKeyARN), env.UpdatedAt,
		).Scan(&env.UpdatedAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return q.refusedEnvironmentUpdate(ctx, projectID, environmentID, env.ID)
			}
			if violatesUnique(err, environmentSlugIndex) {
				return refusedAs(ErrEnvironmentSlugTaken, err)
			}
			return err
		}
		if env.Variables == nil {
			return nil
		}
		// An empty set arrives as a NULL array, which would match no row.
		if _, err := q.db.Exec(ctx, `
			DELETE FROM secrets
			WHERE project_id = $1 AND environment_id = $2 AND scope_kind = 'environment'
			  AND NOT (name = ANY(COALESCE($3::text[], '{}')))`,
			projectID, env.ID, sortedKeys(env.Variables),
		); err != nil {
			return fmt.Errorf("remove variables: %w", err)
		}
		return q.writeVariables(ctx, projectID, env.ID, variables)
	}

	// A refused update can leave the row locked. Rolling it back releases the row, which a second try
	// locks after the tree.
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error { return q.atomically(ctx, update) })
	if err != nil {
		return fmt.Errorf("update environment: %w", err)
	}
	if env.Variables != nil {
		env.VariableKeys = sortedKeys(env.Variables)
	}
	return nil
}

// refusedEnvironmentUpdate tells an environment outside the scope from one that was changed meanwhile.
func (q *Queries) refusedEnvironmentUpdate(ctx context.Context, projectID, environmentID, id string) error {
	var found bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM environments WHERE id = $1 AND `+environmentInScope()+`)`,
		id, projectID, environmentID).Scan(&found); err != nil {
		return err
	}
	if !found {
		return ErrEnvironmentNotFound
	}
	return ErrRowChanged
}

// ArchiveEnvironment stops new runs in an environment: its jobs are paused,
// which also stops their schedules. Secrets and variables are kept. Runs that
// already exist are not touched.
func (q *Queries) ArchiveEnvironment(ctx context.Context, scope TenantScope, id string) (*domain.Environment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ArchiveEnvironment")
	defer span.End()

	return q.setEnvironmentArchived(ctx, scope, id, true)
}

// UnarchiveEnvironment undoes ArchiveEnvironment and resumes the jobs it
// paused. A job paused for another reason stays paused.
func (q *Queries) UnarchiveEnvironment(ctx context.Context, scope TenantScope, id string) (*domain.Environment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UnarchiveEnvironment")
	defer span.End()

	return q.setEnvironmentArchived(ctx, scope, id, false)
}

func (q *Queries) setEnvironmentArchived(ctx context.Context, scope TenantScope, id string, archived bool) (*domain.Environment, error) {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("archive environment: %w", err)
	}

	var env *domain.Environment
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if _, err := q.db.Exec(ctx, `
			UPDATE environments
			SET archived_at = CASE WHEN $4 THEN NOW() END, updated_at = NOW()
			WHERE id = $1 AND `+environmentInScope()+` AND (archived_at IS NULL) = $4`,
			id, projectID, environmentID, archived,
		); err != nil {
			return err
		}
		jobs := `
			UPDATE jobs SET paused = FALSE, paused_at = NULL, pause_reason = NULL, updated_at = NOW()
			WHERE project_id = $1 AND environment_id = $2 AND paused AND pause_reason = $3`
		if archived {
			jobs = `
			UPDATE jobs SET paused = TRUE, paused_at = NOW(), pause_reason = $3, updated_at = NOW()
			WHERE project_id = $1 AND environment_id = $2 AND NOT paused`
		}
		// The read refuses an environment outside the scope before any job of
		// it changes.
		current, err := q.GetEnvironment(ctx, scope, id)
		if err != nil {
			return err
		}
		if _, err := q.db.Exec(ctx, jobs, projectID, current.ID, domain.PauseReasonEnvironmentArchived); err != nil {
			return fmt.Errorf("pause environment jobs: %w", err)
		}
		env = current
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("archive environment: %w", err)
	}
	return env, nil
}

// DeleteEnvironment removes an environment and its secrets. A standard
// environment, one that others inherit from, and one with jobs are refused.
func (q *Queries) DeleteEnvironment(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteEnvironment")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete environment: %w", err)
	}

	return q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		return q.deleteEnvironmentRow(ctx, projectID, environmentID, id)
	})
}

func (q *Queries) deleteEnvironmentRow(ctx context.Context, projectID, environmentID, id string) error {
	// Prevent deletion of standard environments.
	query := `DELETE FROM environments WHERE id = $1 AND ` + environmentInScope() + ` AND is_standard = FALSE`
	tag, err := q.db.Exec(ctx, query, id, projectID, environmentID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			if pgErr.ConstraintName == "environments_parent_environment_id_fkey" {
				return refusedAs(ErrEnvironmentHasChildren, err)
			}
			return refusedAs(ErrEnvironmentInUse, err)
		}
		return fmt.Errorf("delete environment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Check if the environment exists but is standard.
		var isStandard bool
		checkErr := q.db.QueryRow(ctx,
			`SELECT is_standard FROM environments WHERE id = $1 AND `+environmentInScope(),
			id, projectID, environmentID,
		).Scan(&isStandard)
		if checkErr != nil {
			return ErrEnvironmentNotFound
		}
		if isStandard {
			return ErrStandardEnvironment
		}
		return ErrEnvironmentNotFound
	}

	return nil
}

// environmentChain returns the ids of an environment and its parents, the root
// first. Every row carries the scope's project, so inheritance never crosses
// projects.
func (q *Queries) environmentChain(ctx context.Context, scope TenantScope, id string) (projectID string, chain []string, err error) {
	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return "", nil, err
	}
	rows, err := q.db.Query(ctx, `
		WITH RECURSIVE chain AS (
			SELECT id, project_id, parent_environment_id, 1 AS depth
			FROM environments
			WHERE id = $1
			  AND project_id = $3
			  AND ($4::text = '' OR id = NULLIF($4::text, '')::uuid)
			  AND `+liveProject("$3")+`
			UNION ALL
			SELECT e.id, e.project_id, e.parent_environment_id, c.depth + 1
			FROM environments e
			JOIN chain c ON e.id = c.parent_environment_id
			WHERE c.depth <= $2
			  AND e.project_id = c.project_id
		)
		SELECT id::text FROM chain ORDER BY depth DESC`,
		id, maxEnvironmentDepth, projectID, environmentID,
	)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()

	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", nil, err
	}
	switch {
	case len(ids) == 0:
		return "", nil, ErrEnvironmentNotFound
	case len(ids) > maxEnvironmentDepth:
		return "", nil, ErrEnvironmentParentDepth
	}
	return projectID, ids, nil
}

// chainVariable is one variable of one environment in an inheritance chain.
type chainVariable struct {
	environmentID string
	name          string
	envelope      domain.SealedValue
}

// chainVariables reads the variables of a chain, the root's first, so a later
// entry of the same name is the one that applies.
func (q *Queries) chainVariables(ctx context.Context, projectID string, chain []string) ([]chainVariable, error) {
	rows, err := q.db.Query(ctx, `
		SELECT s.environment_id::text, s.name, s.value_sealed
		FROM secrets s
		WHERE s.project_id = $1 AND s.scope_kind = 'environment' AND s.environment_id = ANY($2::uuid[])
		ORDER BY array_position($2::uuid[], s.environment_id), s.name`,
		projectID, chain,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var variables []chainVariable
	for rows.Next() {
		var v chainVariable
		var envelope []byte
		if err := rows.Scan(&v.environmentID, &v.name, &envelope); err != nil {
			return nil, err
		}
		v.envelope = domain.NewSealedValue(envelope)
		variables = append(variables, v)
	}
	return variables, rows.Err()
}

// GetResolvedEnvironmentVariables opens an environment's variables, inherited
// ones included. One value that cannot be opened fails the call.
func (q *Queries) GetResolvedEnvironmentVariables(ctx context.Context, scope TenantScope, id string) (map[string]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetResolvedEnvironmentVariables")
	defer span.End()

	projectID, chain, err := q.environmentChain(ctx, scope, id)
	if err != nil {
		return nil, fmt.Errorf("resolve environment variables: %w", err)
	}
	variables, err := q.chainVariables(ctx, projectID, chain)
	if err != nil {
		return nil, fmt.Errorf("resolve environment variables: %w", err)
	}

	// A child's variable replaces its parent's before anything is opened.
	winners := make(map[string]chainVariable, len(variables))
	for _, v := range variables {
		winners[v.name] = v
	}
	names := slices.Sorted(maps.Keys(winners))
	environmentIDs := make([]string, len(names))
	envelopes := make([]domain.SealedValue, len(names))
	for i, name := range names {
		environmentIDs[i], envelopes[i] = winners[name].environmentID, winners[name].envelope
	}
	values, failed, err := q.openEnvironmentValues(ctx, projectID, environmentIDs, envelopes)
	if err != nil {
		if failed >= 0 {
			return nil, fmt.Errorf("resolve environment variables: variable %s: %w", names[failed], err)
		}
		return nil, fmt.Errorf("resolve environment variables: %w", err)
	}
	resolved := make(map[string]string, len(names))
	for i, name := range names {
		resolved[name] = string(values[i].Reveal())
		values[i].Destroy() //nolint:nilaway // values holds one entry per envelope
	}
	return resolved, nil
}

// LookupResolvedEnvironmentVariable opens one variable of an environment,
// inherited ones included, and no other. found is false when no environment of
// the chain defines name.
func (q *Queries) LookupResolvedEnvironmentVariable(
	ctx context.Context, scope TenantScope, id, name string,
) (value string, found bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LookupResolvedEnvironmentVariable")
	defer span.End()

	projectID, chain, err := q.environmentChain(ctx, scope, id)
	if err != nil {
		return "", false, fmt.Errorf("look up environment variable: %w", err)
	}
	// The chain is root first, so the last position is the nearest environment.
	var environmentID string
	var envelope []byte
	err = q.db.QueryRow(ctx, `
		SELECT s.environment_id::text, s.value_sealed
		FROM secrets s
		WHERE s.project_id = $1 AND s.scope_kind = 'environment' AND s.environment_id = ANY($2::uuid[]) AND s.name = $3
		ORDER BY array_position($2::uuid[], s.environment_id) DESC
		LIMIT 1`,
		projectID, chain, name,
	).Scan(&environmentID, &envelope)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("look up environment variable %s: %w", name, err)
	}
	secret, err := q.openValue(ctx, projectID, environmentID, domain.NewSealedValue(envelope))
	if err != nil {
		return "", false, fmt.Errorf("look up environment variable %s: %w", name, err)
	}
	defer secret.Destroy()
	return string(secret.Reveal()), true, nil
}

// ListResolvedEnvironmentVariableNames names an environment's variables,
// inherited ones included, without opening any value.
func (q *Queries) ListResolvedEnvironmentVariableNames(ctx context.Context, scope TenantScope, id string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListResolvedEnvironmentVariableNames")
	defer span.End()

	projectID, chain, err := q.environmentChain(ctx, scope, id)
	if err != nil {
		return nil, fmt.Errorf("list environment variable names: %w", err)
	}
	variables, err := q.chainVariables(ctx, projectID, chain)
	if err != nil {
		return nil, fmt.Errorf("list environment variable names: %w", err)
	}
	names := make(map[string]string, len(variables))
	for _, v := range variables {
		names[v.name] = ""
	}
	return sortedKeys(names), nil
}

func scanEnvironment(scanner scanTarget) (*domain.Environment, error) {
	var env domain.Environment
	var parentID *string

	err := scanner.Scan(
		&env.ID,
		&env.ProjectID,
		&env.Name,
		&env.Slug,
		&parentID,
		&env.IsStandard,
		&env.ArchivedAt,
		&env.KMSKeyARN,
		&env.CreatedAt,
		&env.UpdatedAt,
		&env.VariableKeys,
	)
	if err != nil {
		return nil, err
	}

	if parentID != nil {
		env.ParentID = *parentID
	}
	if len(env.VariableKeys) == 0 {
		env.VariableKeys = nil
	}

	return &env, nil
}
