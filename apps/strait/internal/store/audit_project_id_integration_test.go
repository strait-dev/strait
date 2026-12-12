//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// An audit event with no project is stored under the nil uuid, keeps an empty
// project everywhere outside the table, is visible to no tenant, and is trimmed
// by the cross-project retention sweep.
func TestAuditEventsWithoutProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	key, err := store.DeriveAuditSigningKey("projectless-audit-secret")
	require.NoError(t, err)
	q.SetAuditSigningKey(key)

	base := time.Now().UTC().Add(-400 * 24 * time.Hour).Truncate(time.Hour)
	ids := make([]string, 0, 4)
	for i := range 4 {
		q.SetRecordClock(func() time.Time { return base.Add(time.Duration(i) * time.Hour) })
		ids = append(ids, insertTestChain(ctx, t, q, "", 1)...)
	}
	q.SetRecordClock(nil)

	var stored int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM record_entries WHERE project_id = $1`, uuid.Nil.String()).Scan(&stored))
	assert.Equal(t, len(ids), stored)

	got, err := q.GetAuditEvent(ctx, "", ids[0])
	require.NoError(t, err)
	assert.Empty(t, got.ProjectID)

	verification, err := q.VerifyAuditChain(ctx, "")
	require.NoError(t, err)
	assert.True(t, verification.Valid, verification.Error)
	assert.Equal(t, len(ids), verification.EventsChecked)

	const count = "SELECT count(*) FROM record_entries"
	assert.Zero(t, countAsProject(t, ctx, testDB.Pool, testutil.ID("projectless-audit-tenant"), count))
	assert.Zero(t, countAsProject(t, ctx, testDB.Pool, uuid.Nil.String(), count))

	chains, err := q.ListRecordChains(ctx, store.NewSystemScope("record-retention"))
	require.NoError(t, err)
	require.Len(t, chains, 1)
	assert.Empty(t, chains[0].ProjectID())
	trim, err := q.TrimRecordChain(ctx, chains[0], base.Add(90*time.Minute))
	require.NoError(t, err)
	assert.EqualValues(t, 2, trim.Deleted)

	// Two survivors and the retention entry.
	verification, err = q.VerifyAuditChain(ctx, "")
	require.NoError(t, err)
	assert.True(t, verification.Valid, verification.Error)
	assert.Equal(t, 3, verification.EventsChecked)
}
