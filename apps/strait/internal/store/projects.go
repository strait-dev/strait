package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
)

var (
	ErrProjectNotFound = errors.New("project not found")

	// ErrProjectContextMismatch is returned when a tenant-scoped write
	// attempts to create or mutate data outside the database project context.
	ErrProjectContextMismatch = errors.New("project context mismatch")

	// ErrProjectOrgMismatch is returned by CreateProject when a project with
	// the requested ID already exists but belongs to a different org. This
	// blocks the org-takeover attack where an upsert would silently move a
	// project from one tenant to another by replaying its ID with an
	// attacker-controlled org_id.
	ErrProjectOrgMismatch = errors.New("project already exists in a different organization")

	// ErrProjectSlugTaken means a live project of the organization has the slug.
	ErrProjectSlugTaken = errors.New("project slug already in use in this organization")

	// ErrProjectActiveRuns means a project was not deleted because runs of it
	// have not finished.
	ErrProjectActiveRuns = errors.New("project has active runs")
)

const projectColumns = `id::text, COALESCE(org_ref_of(org_id), ''), name, COALESCE(slug, ''), suspended_at, created_at, updated_at`

func scanProject(scanner scanTarget) (*domain.Project, error) {
	var p domain.Project
	if err := scanner.Scan(&p.ID, &p.OrgID, &p.Name, &p.Slug, &p.SuspendedAt, &p.CreatedAt, &p.UpdatedAt); err != nil {
		return nil, err
	}
	return &p, nil
}

// ensureOrganization returns the id of the organization with an external
// reference, creating it if there is none.
func (q *Queries) ensureOrganization(ctx context.Context, externalRef string) (string, error) {
	var id string
	err := q.db.QueryRow(ctx, `
		INSERT INTO organizations (external_ref) VALUES ($1)
		ON CONFLICT (external_ref) DO UPDATE SET external_ref = EXCLUDED.external_ref
		RETURNING id::text`, externalRef,
	).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("ensure organization: %w", err)
	}
	return id, nil
}

// CreateProject writes one project row, with none of what a new project comes
// with; ProvisionProject creates a usable project. It makes a tenant rather
// than reading within one, so it takes no scope. On conflict (same ID), it
// refreshes name and updated_at and clears any prior tombstone, but only when
// the supplied org_id matches the existing row's (or is empty, meaning the
// caller does not assert the org) and the purge has not started on it. It never
// changes org_id on conflict.
func (q *Queries) CreateProject(ctx context.Context, project *domain.Project) error {
	orgID := ""
	if project.OrgID != "" {
		var err error
		if orgID, err = q.ensureOrganization(ctx, project.OrgID); err != nil {
			return fmt.Errorf("create project: %w", err)
		}
	}
	err := q.db.QueryRow(ctx, `
		INSERT INTO projects (id, org_id, name, slug, created_at, updated_at, deleted_at)
		VALUES ($1, NULLIF($2, '')::uuid, $3, NULLIF($4, ''), CURRENT_TIMESTAMP, NOW(), NULL)
		ON CONFLICT (id) DO UPDATE SET
			name       = EXCLUDED.name,
			updated_at = NOW(),
			deleted_at = NULL
		WHERE (projects.org_id = EXCLUDED.org_id OR EXCLUDED.org_id IS NULL)
		  AND projects.purge_started_at IS NULL
		RETURNING created_at, updated_at`,
		project.ID, orgID, project.Name, project.Slug,
	).Scan(&project.CreatedAt, &project.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrProjectOrgMismatch
		}
		if isProjectSlugConflict(err) {
			return ErrProjectSlugTaken
		}
		return fmt.Errorf("create project: %w", err)
	}
	return nil
}

func isProjectSlugConflict(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "idx_projects_org_slug_live"
}

// ProvisionProject creates a project with its organization, standard
// environments, and system roles in one transaction, so a failure leaves
// nothing behind. A project of the organization deleted under the same slug
// within domain.ProjectReviveWindow is brought back instead, and project then
// holds its id. admit runs under the organization's creation lock; its error
// aborts the create.
func (q *Queries) ProvisionProject(ctx context.Context, project *domain.Project, admit func(ctx context.Context) error) (revived bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ProvisionProject")
	defer span.End()

	if _, ok := q.db.(TxBeginner); !ok {
		return false, noTxSupportError("provision project")
	}
	requested := *project
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		// A retried transaction starts from what the caller asked for.
		*project = requested
		revived = false

		orgID := ""
		if project.OrgID != "" {
			var err error
			if orgID, err = tq.ensureOrganization(ctx, project.OrgID); err != nil {
				return err
			}
			if _, err := tq.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "project_create:"+orgID); err != nil {
				return fmt.Errorf("lock organization: %w", err)
			}
		}
		if admit != nil {
			if err := admit(ctx); err != nil {
				return err
			}
		}
		slug, tombstone, err := tq.claimProjectSlug(ctx, orgID, project.Name, project.Slug)
		if err != nil {
			return err
		}
		project.Slug = slug
		revived = tombstone != ""
		if revived {
			project.ID = tombstone
		} else if project.ID == "" {
			project.ID = uuid.Must(uuid.NewV7()).String()
		}
		return tq.inProjectContext(ctx, project.ID, func() error {
			return tq.writeProvisionedProject(ctx, project, orgID, revived)
		})
	})
	if err != nil {
		return false, fmt.Errorf("provision project: %w", err)
	}
	return revived, nil
}

func (q *Queries) writeProvisionedProject(ctx context.Context, project *domain.Project, orgID string, revived bool) error {
	query := `
		INSERT INTO projects (id, org_id, name, slug)
		VALUES ($1, NULLIF($2, '')::uuid, $3, $4)
		RETURNING suspended_at, created_at, updated_at`
	args := []any{project.ID, orgID, project.Name, project.Slug}
	if revived {
		query = `
		UPDATE projects SET deleted_at = NULL, name = $3, slug = $4, updated_at = NOW()
		WHERE id = $1 AND org_id = $2::uuid
		RETURNING suspended_at, created_at, updated_at`
	}
	if err := q.db.QueryRow(ctx, query, args...).Scan(&project.SuspendedAt, &project.CreatedAt, &project.UpdatedAt); err != nil {
		if isProjectSlugConflict(err) {
			return ErrProjectSlugTaken
		}
		return fmt.Errorf("write project: %w", err)
	}
	for _, slug := range domain.StandardEnvironmentSlugs {
		if _, err := q.db.Exec(ctx, `
			INSERT INTO environments (id, project_id, name, slug, is_standard)
			VALUES ($1, $2, $3, $4, TRUE)
			ON CONFLICT (project_id, slug) DO NOTHING`,
			uuid.Must(uuid.NewV7()).String(), project.ID, domain.StandardEnvironmentNames[slug], slug,
		); err != nil {
			return fmt.Errorf("create standard environment %s: %w", slug, err)
		}
	}
	return q.SeedProjectSystemRoles(ctx, project.ID)
}

// claimProjectSlug picks the slug of a new project. A requested slug held by a
// live project is refused; a slug derived from the name takes a number instead.
// tombstone is the id of a recently deleted project to revive.
func (q *Queries) claimProjectSlug(ctx context.Context, orgID, name, requested string) (slug, tombstone string, err error) {
	slug = requested
	if slug == "" {
		slug = ProjectSlug(name)
	}
	if orgID == "" {
		return slug, "", nil
	}
	taken := func(candidate string) (bool, error) {
		var exists bool
		err := q.db.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM projects WHERE org_id = $1 AND slug = $2 AND deleted_at IS NULL)`,
			orgID, candidate,
		).Scan(&exists)
		if err != nil {
			return false, fmt.Errorf("check project slug: %w", err)
		}
		return exists, nil
	}
	exists, err := taken(slug)
	if err != nil {
		return "", "", err
	}
	if !exists {
		err = q.db.QueryRow(ctx, `
			SELECT id::text FROM projects
			WHERE org_id = $1 AND slug = $2 AND deleted_at > NOW() - make_interval(secs => $3)
			  AND purge_started_at IS NULL
			ORDER BY deleted_at DESC
			LIMIT 1
			FOR UPDATE`,
			orgID, slug, domain.ProjectReviveWindow.Seconds(),
		).Scan(&tombstone)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return "", "", fmt.Errorf("find deleted project: %w", err)
		}
		return slug, tombstone, nil
	}
	if requested != "" {
		return "", "", ErrProjectSlugTaken
	}
	const attempts = 50
	for n := 2; n < attempts; n++ {
		candidate := fmt.Sprintf("%s-%d", slug, n)
		exists, err := taken(candidate)
		if err != nil {
			return "", "", err
		}
		if !exists {
			return candidate, "", nil
		}
	}
	return slug + "-" + uuid.NewString()[:8], "", nil
}

const maxProjectSlugLen = 48

// ProjectSlug derives a slug from a project name: lower-case letters and
// digits, with one hyphen for each run of anything else.
func ProjectSlug(name string) string {
	var b strings.Builder
	gap := false
	for _, r := range strings.ToLower(name) {
		if r > unicode.MaxASCII || (!unicode.IsLetter(r) && !unicode.IsDigit(r)) {
			gap = b.Len() > 0
			continue
		}
		if gap {
			b.WriteByte('-')
			gap = false
		}
		b.WriteRune(r)
		if b.Len() >= maxProjectSlugLen {
			break
		}
	}
	if b.Len() == 0 {
		return "project"
	}
	return b.String()
}

// inProjectContext runs fn with the transaction's row level security context
// set to projectID, then restores it. An error from fn aborts the transaction,
// which restores the setting too.
func (q *Queries) inProjectContext(ctx context.Context, projectID string, fn func() error) error {
	var previous string
	if err := q.db.QueryRow(ctx, `SELECT COALESCE(current_setting('app.current_project_id', true), '')`).Scan(&previous); err != nil {
		return fmt.Errorf("read project context: %w", err)
	}
	if err := q.SetProjectContext(ctx, projectID); err != nil {
		return err
	}
	if err := fn(); err != nil {
		return err
	}
	return q.SetProjectContext(ctx, previous)
}

// GetProject returns the live project the scope names, or ErrProjectNotFound.
func (q *Queries) GetProject(ctx context.Context, scope ProjectScope) (*domain.Project, error) {
	id, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get project: %w", err)
	}

	p, err := scanProject(q.db.QueryRow(ctx,
		`SELECT `+projectColumns+` FROM projects WHERE id = $1 AND deleted_at IS NULL`, id,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrProjectNotFound
		}
		return nil, fmt.Errorf("get project: %w", err)
	}
	return p, nil
}

// ListProjectsByOrg returns the organization's live projects ordered by created_at.
func (q *Queries) ListProjectsByOrg(ctx context.Context, org OrgScope) ([]domain.Project, error) {
	projectIDs, err := bindOrgScope(org)
	if err != nil {
		return nil, fmt.Errorf("list projects by org: %w", err)
	}

	rows, err := q.db.Query(ctx, `
		SELECT `+projectColumns+`
		FROM projects
		WHERE id = ANY($1::uuid[])
		  AND org_id = org_id_of($2)
		  AND deleted_at IS NULL
		ORDER BY created_at ASC`, projectIDs, org.OrgID())
	if err != nil {
		return nil, fmt.Errorf("list projects by org: %w", err)
	}
	defer rows.Close()

	var projects []domain.Project
	for rows.Next() {
		p, err := scanProject(rows)
		if err != nil {
			return nil, fmt.Errorf("scan project: %w", err)
		}
		projects = append(projects, *p)
	}
	return projects, rows.Err()
}

// DeleteProject tombstones a project and removes its access records in one
// transaction. It refuses while runs of the project are unfinished, holding the
// project row so that no run starts between that check and the commit. Jobs and
// workflows are disabled rather than deleted, and environments, secrets, and
// settings stay so the project can be revived until it is purged.
func (q *Queries) DeleteProject(ctx context.Context, scope ProjectScope) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteProject")
	defer span.End()

	id, _, err := bindScope(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete project: %w", err)
	}
	// The runs, keys, jobs, and workflows are the target's rows, which row level
	// security hides from a request transaction that names another project.
	return q.atomically(ctx, func(ctx context.Context, tq *Queries) error {
		return tq.inProjectContext(ctx, id, func() error {
			return tq.deleteProjectRows(ctx, id)
		})
	})
}

func (q *Queries) deleteProjectRows(ctx context.Context, id string) error {
	var locked bool
	err := q.db.QueryRow(ctx,
		`SELECT TRUE FROM projects WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`, id,
	).Scan(&locked)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrProjectNotFound
		}
		return fmt.Errorf("lock project: %w", err)
	}

	var active bool
	err = q.db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM runs
			WHERE project_id = $1 AND state IN ('scheduled', 'queued', 'running', 'waiting', 'paused')
		) OR EXISTS (
			SELECT 1 FROM workflow_runs
			WHERE project_id = $1 AND status IN ('pending', 'running', 'paused', 'compensating')
		)`, id,
	).Scan(&active)
	if err != nil {
		return fmt.Errorf("check active runs: %w", err)
	}
	if active {
		return ErrProjectActiveRuns
	}

	cleanupQueries := []string{
		`DELETE FROM project_member_roles WHERE project_id = $1`,
		`DELETE FROM project_roles WHERE project_id = $1`,
		`DELETE FROM api_keys WHERE project_id = $1`,
		// Leases go first: a flush or a reap of one writes the project's usage_daily.
		`DELETE FROM usage_leases WHERE project_id = $1`,
		`DELETE FROM usage_daily WHERE project_id = $1`,
		`UPDATE jobs SET enabled = false WHERE project_id = $1`,
		`UPDATE workflows SET enabled = false WHERE project_id = $1`,
		`UPDATE projects SET deleted_at = NOW(), updated_at = NOW() WHERE id = $1`,
	}
	for _, query := range cleanupQueries {
		if _, err := q.db.Exec(ctx, query, id); err != nil {
			return fmt.Errorf("delete project cleanup: %w", err)
		}
	}
	return nil
}

// SetProjectSuspended suspends a project, or lifts its suspension. A suspended
// project can be read but takes no new runs or writes.
func (q *Queries) SetProjectSuspended(ctx context.Context, scope ProjectScope, suspended bool) (*domain.Project, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetProjectSuspended")
	defer span.End()

	id, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("suspend project: %w", err)
	}
	var project *domain.Project
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		return q.inProjectContext(ctx, id, func() error {
			var err error
			project, err = scanProject(q.db.QueryRow(ctx, `
				UPDATE projects
				SET suspended_at = CASE WHEN $2 THEN COALESCE(suspended_at, NOW()) END,
				    updated_at = NOW()
				WHERE id = $1 AND deleted_at IS NULL
				RETURNING `+projectColumns, id, suspended))
			return err
		})
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrProjectNotFound
		}
		return nil, fmt.Errorf("suspend project: %w", err)
	}
	return project, nil
}

// ProjectState says whether a project takes new work.
type ProjectState struct {
	Suspended bool
	Deleted   bool
}

// GetProjectState returns the state of the scope's project. A project with no
// row takes work.
func (q *Queries) GetProjectState(ctx context.Context, scope ProjectScope) (ProjectState, error) {
	id, _, err := bindScope(ctx, scope)
	if err != nil {
		return ProjectState{}, fmt.Errorf("get project state: %w", err)
	}
	var state ProjectState
	err = q.db.QueryRow(ctx,
		`SELECT suspended_at IS NOT NULL, deleted_at IS NOT NULL FROM projects WHERE id = $1`, id,
	).Scan(&state.Suspended, &state.Deleted)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return ProjectState{}, fmt.Errorf("get project state: %w", err)
	}
	return state, nil
}

// CountProjectsByOrg returns the number of live projects in an organization.
func (q *Queries) CountProjectsByOrg(ctx context.Context, org OrgScope) (int, error) {
	projectIDs, err := bindOrgScope(org)
	if err != nil {
		return 0, fmt.Errorf("count projects by org: %w", err)
	}

	var count int
	err = q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM projects WHERE id = ANY($1::uuid[]) AND org_id = org_id_of($2) AND deleted_at IS NULL`,
		projectIDs, org.OrgID(),
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count projects by org: %w", err)
	}
	return count, nil
}

// IsProjectRunnable reports whether a project is active and allowed to execute
// scheduled or workflow-triggered work.
func (q *Queries) IsProjectRunnable(ctx context.Context, scope ProjectScope) (bool, error) {
	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("check project runnable: %w", err)
	}

	var runnable bool
	err = q.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM projects
			WHERE id = $1
			  AND deleted_at IS NULL
			  AND suspended_at IS NULL
		)
	`, projectID).Scan(&runnable)
	if err != nil {
		return false, fmt.Errorf("check project runnable: %w", err)
	}
	return runnable, nil
}
