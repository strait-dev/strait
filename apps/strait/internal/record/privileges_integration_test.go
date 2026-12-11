//go:build integration

package record_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// asAppRole runs fn in a transaction held by the application role, scoped to the
// project, and rolls it back.
func (f recordFixture) asAppRole(t *testing.T, project string, fn func(tx pgx.Tx)) {
	t.Helper()
	tx, err := recordDB.Pool.Begin(f.ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(f.ctx)) }()
	_, err = tx.Exec(f.ctx, `SELECT set_config('app.current_project_id', $1, true)`, project)
	require.NoError(t, err)
	_, err = tx.Exec(f.ctx, `SET LOCAL ROLE strait_app`)
	require.NoError(t, err)
	fn(tx)
}

func assertSQLState(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, code, pgErr.Code, pgErr.Message)
}

func TestAppRolePrivileges(t *testing.T) {
	project := testutil.ID("record-privileges")
	const insufficientPrivilege, checkViolation = "42501", "23514"

	refused := map[string]string{
		"update an entry":     `UPDATE record_entries SET data = '{}'`,
		"delete an entry":     `DELETE FROM record_entries`,
		"truncate entries":    `TRUNCATE record_entries`,
		"delete a checkpoint": `DELETE FROM record_checkpoints`,
		"update a checkpoint": `UPDATE record_checkpoints SET seq = seq`,
		"delete a head":       `DELETE FROM record_heads`,
		"delete a legal hold": `DELETE FROM record_legal_holds`,
	}
	for name, statement := range refused {
		t.Run("REC-012 the app role cannot "+name, func(t *testing.T) {
			f := newRecordFixture(t)
			f.append(t, project, 2)

			f.asAppRole(t, project, func(tx pgx.Tx) {
				_, err := tx.Exec(f.ctx, statement)
				assertSQLState(t, err, insufficientPrivilege)
			})
		})
	}

	t.Run("REC-012 the app role can append and read", func(t *testing.T) {
		f := newRecordFixture(t)
		f.asAppRole(t, project, func(tx pgx.Tx) {
			queries := store.New(tx)
			key, err := store.DeriveAuditSigningKey("record-test-secret")
			require.NoError(t, err)
			queries.SetAuditSigningKey(key)

			require.NoError(t, queries.AppendAuditEvents(f.ctx, &domain.AuditEvent{
				ProjectID: project, Action: domain.AuditActionJobCreated, ResourceType: "job",
			}))
			result, err := queries.VerifyAuditChain(f.ctx, project)
			require.NoError(t, err)
			assert.True(t, result.Valid, result.Error)
			restricted, err := queries.AuditEventsDMLRestricted(f.ctx)
			require.NoError(t, err)
			assert.True(t, restricted)
		})
	})

	trim := func(t *testing.T, f recordFixture, tx pgx.Tx, project string, through int) error {
		t.Helper()
		var deleted int64
		return tx.QueryRow(f.ctx, `SELECT record_trim($1::uuid, $2)`, project, through).Scan(&deleted)
	}
	anchor := `INSERT INTO record_checkpoints (project_id, seq, entry_hash, kind)
		SELECT project_id, seq, entry_hash, 'retention_anchor' FROM record_entries WHERE project_id = $1 AND seq = $2`

	t.Run("REC-012 the trim function needs an anchor", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(400))

		f.asAppRole(t, project, func(tx pgx.Tx) {
			assertSQLState(t, trim(t, f, tx, project, 1), checkViolation)
		})
	})

	t.Run("REC-012 the trim function keeps entries younger than a year", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(300))
		f.exec(t, anchor, project, 1)

		f.asAppRole(t, project, func(tx pgx.Tx) {
			assertSQLState(t, trim(t, f, tx, project, 1), checkViolation)
		})
	})

	t.Run("REC-012 the trim function keeps held entries", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(400))
		f.exec(t, anchor, project, 1)
		f.exec(t, `INSERT INTO record_legal_holds (project_id, reason) VALUES ($1, 'dispute')`, project)

		f.asAppRole(t, project, func(tx pgx.Tx) {
			assertSQLState(t, trim(t, f, tx, project, 1), checkViolation)
		})
	})

	t.Run("REC-012 the trim function refuses another project's chain", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(400))
		f.exec(t, anchor, project, 1)

		f.asAppRole(t, testutil.ID("record-privileges-other"), func(tx pgx.Tx) {
			assertSQLState(t, trim(t, f, tx, project, 1), insufficientPrivilege)
		})
	})
}
