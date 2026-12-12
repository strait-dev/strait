//go:build crash

package crash

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"

	"github.com/jackc/pgx/v5"

	"strait/internal/testutil"
)

// The processes of a stack connect as the application role, as a production
// install does, so row level security holds them to what each context asks for.
const (
	appRole         = "strait_app"
	appRolePassword = "strait-app-crash" //nolint:gosec // the password of a throwaway test database role
	// appRoleLock serializes changes to the role, which every stack of the
	// cluster shares.
	appRoleLock = 0x57a17a99
)

// prepareDatabase migrates the stack database as its owner with the binary
// under test, grants the application role, and arms the tripwire that fails any
// statement reaching a tenant table with no scope.
func (s *Stack) prepareDatabase(ctx context.Context, binary string, env map[string]string) error {
	migrate := exec.CommandContext(ctx, binary, "migrate", "up")
	migrate.Env = os.Environ()
	for name, value := range env {
		migrate.Env = append(migrate.Env, name+"="+value)
	}
	migrate.Env = append(migrate.Env, "DATABASE_URL="+s.dbURL)
	if out, err := migrate.CombinedOutput(); err != nil {
		return fmt.Errorf("migrate stack database: %w\n%s", err, out)
	}

	if err := pgx.BeginFunc(ctx, s.env.DB.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, fmt.Sprintf(`
			SELECT pg_advisory_xact_lock(%d);
			DO $$ BEGIN
				IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') THEN
					CREATE ROLE %s NOLOGIN;
				END IF;
			END $$;
			ALTER ROLE %s LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '%s'`,
			appRoleLock, appRole, appRole, appRole, appRolePassword), pgx.QueryExecModeSimpleProtocol)
		return err
	}); err != nil {
		return fmt.Errorf("prepare application role: %w", err)
	}

	owner, err := openCheckerPool(ctx, s.dbURL)
	if err != nil {
		return err
	}
	defer owner.Close()
	if _, err := owner.Exec(ctx, "SELECT strait_grant_app_role($1)", appRole); err != nil {
		return fmt.Errorf("grant application role: %w", err)
	}
	return testutil.TripUnscopedAccess(ctx, owner)
}

// appURL is databaseURL signed in as the application role.
func appURL(databaseURL string) (string, error) {
	u, err := url.Parse(databaseURL)
	if err != nil {
		return "", fmt.Errorf("parse database url: %w", err)
	}
	u.User = url.UserPassword(appRole, appRolePassword)
	return u.String(), nil
}

// checkNoUnscopedAccess fails the test when a process reached a tenant table
// without naming a project or asking for the platform scope.
func (s *Stack) checkNoUnscopedAccess(ctx context.Context) {
	n, err := testutil.UnscopedAccessCount(ctx, s.DB)
	if err != nil {
		s.tb.Errorf("crash harness: %v", err)
		return
	}
	if n == 0 {
		return
	}
	s.tb.Errorf("crash harness: %d statements reached a tenant table with no scope\n%s", n, strings.Join(s.refusedStatements(), "\n"))
}

// refusedStatements returns the log lines of every process about statements row
// level security refused.
func (s *Stack) refusedStatements() []string {
	var lines []string
	for _, p := range s.procs {
		for _, line := range p.RefusedStatementLogs() {
			lines = append(lines, p.Name()+": "+line)
		}
	}
	return lines
}
