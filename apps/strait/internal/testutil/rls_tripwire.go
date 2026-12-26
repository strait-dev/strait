package testutil

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TripUnscopedAccess replaces rls_platform() in the database of db, so that a
// session reaching a tenant table with neither a project nor the platform scope
// fails and is counted. The real function only shows such a session no rows,
// which a test cannot tell from an empty table.
func TripUnscopedAccess(ctx context.Context, db *pgxpool.Pool) error {
	// The startup scope check calls the function by itself and expects false.
	_, err := db.Exec(ctx, `
		CREATE SEQUENCE IF NOT EXISTS rls_tripwire;
		GRANT USAGE ON SEQUENCE rls_tripwire TO PUBLIC;
		CREATE OR REPLACE FUNCTION rls_platform() RETURNS boolean
		LANGUAGE plpgsql VOLATILE AS $$
		BEGIN
			IF COALESCE(current_setting('app.current_project_id', true), '') <> '' THEN
				RETURN false;
			END IF;
			IF COALESCE(current_setting('app.platform_scope', true), '') = 'on' THEN
				RETURN true;
			END IF;
			IF current_query() = 'SELECT rls_platform()' THEN
				RETURN false;
			END IF;
			PERFORM nextval('rls_tripwire');
			RAISE EXCEPTION 'unscoped tenant access: %', current_query() USING ERRCODE = 'SW002';
		END $$`)
	if err != nil {
		return fmt.Errorf("install unscoped access tripwire: %w", err)
	}
	return nil
}

// UnscopedAccessCount returns how often the tripwire of TripUnscopedAccess has
// fired.
func UnscopedAccessCount(ctx context.Context, db *pgxpool.Pool) (int64, error) {
	var n int64
	err := db.QueryRow(ctx, `SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM rls_tripwire`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("read unscoped access count: %w", err)
	}
	return n, nil
}
