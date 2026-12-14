//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// refuseAudit makes the Record refuse every entry until the returned function is called.
func (s *timerStack) refuseAudit(t *testing.T) func() {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'audit entry refused'; END $$`)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_audit BEFORE INSERT ON record_entries
		FOR EACH ROW EXECUTE FUNCTION test_refuse_audit()`)
	require.NoError(t, err)
	allow := func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_audit() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	return allow
}
