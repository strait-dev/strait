//go:build integration

package record_test

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

var recordDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	recordDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "record")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	recordDB.Cleanup(ctx)
	os.Exit(code)
}

// recordFixture is a Record on empty tables.
type recordFixture struct {
	ctx     context.Context
	queries *store.Queries
	log     *record.Log
}

func newRecordFixture(t *testing.T) recordFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	require.NoError(t, recordDB.CleanTables(ctx))

	queries := store.New(recordDB.Pool)
	queries.SetSecretEncryptionKey("record-test-encryption-key-000000")
	key, err := store.DeriveAuditSigningKey("record-test-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)
	return recordFixture{ctx: ctx, queries: queries, log: record.New(queries)}
}

func projectScope(t *testing.T, project string) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	return scope
}

func newEntry(i int) *domain.AuditEvent {
	return &domain.AuditEvent{
		ActorID:      "user:record-test",
		ActorType:    "user",
		Action:       domain.AuditActionJobCreated,
		ResourceType: "job",
		ResourceID:   testutil.ID("record-job"),
		Details:      json.RawMessage(`{"i":` + strconv.Itoa(i) + `}`),
	}
}

// append adds n entries to the project's chain and returns them in chain order.
func (f recordFixture) append(t *testing.T, project string, n int) []domain.AuditEvent {
	t.Helper()
	scope := projectScope(t, project)
	entries := make([]domain.AuditEvent, n)
	for i := range n {
		ev := newEntry(i)
		require.NoError(t, f.log.Append(f.ctx, scope, ev))
		entries[i] = *ev
	}
	return entries
}

// appendAt adds one entry stamped with the given time.
func (f recordFixture) appendAt(t *testing.T, project string, at time.Time) domain.AuditEvent {
	t.Helper()
	f.queries.SetRecordClock(func() time.Time { return at })
	defer f.queries.SetRecordClock(nil)
	return f.append(t, project, 1)[0]
}

func (f recordFixture) verify(t *testing.T, project string) *domain.AuditChainVerification {
	t.Helper()
	result, err := f.log.Verify(f.ctx, projectScope(t, project), false)
	require.NoError(t, err)
	return result
}

func (f recordFixture) requireValid(t *testing.T, project string, entries int) {
	t.Helper()
	result := f.verify(t, project)
	require.True(t, result.Valid, result.Error)
	require.Equal(t, entries, result.EventsChecked)
}

func (f recordFixture) entries(t *testing.T, project string) []domain.AuditEvent {
	t.Helper()
	var entries []domain.AuditEvent
	_, err := f.log.Export(f.ctx, projectScope(t, project), record.ExportRequest{To: farFuture()},
		func(ev *domain.AuditEvent) error {
			entries = append(entries, *ev)
			return nil
		})
	require.NoError(t, err)
	return entries
}

// exec runs a statement as the owner of the tables, the way someone with direct
// database access would.
func (f recordFixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := recordDB.Pool.Exec(f.ctx, query, args...)
	require.NoError(t, err)
}

func (f recordFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, recordDB.Pool.QueryRow(f.ctx, query, args...).Scan(&n))
	return n
}

func (f recordFixture) trim(t *testing.T, project string, cutoff time.Time) store.RecordTrim {
	t.Helper()
	chain, err := store.ProjectRecordChain(f.ctx, projectScope(t, project))
	require.NoError(t, err)
	trim, err := f.queries.TrimRecordChain(f.ctx, chain, cutoff)
	require.NoError(t, err)
	return trim
}

// farFuture is an export bound past every entry a test writes.
func farFuture() time.Time { return time.Now().Add(time.Hour) }

// daysAgo is a time old enough for retention when days is over a year.
func daysAgo(days int) time.Time {
	return time.Now().UTC().AddDate(0, 0, -days).Truncate(time.Microsecond)
}
