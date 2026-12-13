package store

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// SQLSTATE codes the store reads from a failed statement.
const (
	sqlStateUniqueViolation     = "23505"
	sqlStateForeignKeyViolation = "23503"
)

// The unique indexes whose violation a create reports as a specific sentinel
// error. Each name is the index in the migrations; a violation of any other
// index is left to the API's generic answer.
const (
	workflowCanaryActiveIndex = "idx_canary_deployments_active_workflow"      // ErrCanaryAlreadyActive
	jobCanaryActiveIndex      = "idx_canary_deployments_active_job"           // ErrCanaryAlreadyActive
	environmentSlugIndex      = "environments_project_id_slug_key"            // ErrEnvironmentSlugTaken
	eventKeyUniqueIndex       = "idx_event_triggers_project_event_key_unique" // ErrEventKeyConflict
	jobSlugUniqueIndex        = "jobs_project_id_slug_key"                    // ErrJobSlugConflict
	oidcMappingUniqueIndex    = "oidc_claim_mappings_claim_key"               // ErrOIDCMappingExists
	projectSlugLiveIndex      = "idx_projects_org_slug_live"                  // ErrProjectSlugTaken
	secretNameUniqueIndex     = "secrets_scope_name_key"                      // ErrJobSecretExists
)

// sentinelError is a sentinel the store reports for a statement the database
// refused. The message is the sentinel's own; the statement error stays in the
// chain, so a caller that does not know the sentinel still sees a refusal.
type sentinelError struct {
	sentinel error
	cause    error
}

func refusedAs(sentinel, cause error) error {
	return &sentinelError{sentinel: sentinel, cause: cause}
}

func (e *sentinelError) Error() string { return e.sentinel.Error() }

func (e *sentinelError) Unwrap() []error { return []error{e.sentinel, e.cause} }

// violatesUnique reports whether err is a unique violation raised by the named
// index or constraint. A create that has a specific message for one key maps it
// to a sentinel error with this check, by name, so a violation of any other key
// is never reported as that conflict. A violation nobody names reaches the API
// as a generic 409.
func violatesUnique(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == sqlStateUniqueViolation && pgErr.ConstraintName == constraint
}
