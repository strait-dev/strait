package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func benchRunForInsert() *domain.JobRun {
	return &domain.JobRun{
		ProjectID: "01a254fc-7f54-700d-ba92-1b627f13bc56",
		JobID:     "01a254fe-305f-716d-add0-fbddaf2d5251",
		Payload:   []byte(`{"p0":true}`),
		Metadata:  map[string]string{"source": "bench"},
	}
}

// BenchmarkPrepareRunInsert is the statement every trigger builds. The text of
// the statement never depends on the run beyond two flags, so it must not be
// rebuilt per run.
func BenchmarkPrepareRunInsert(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		run := benchRunForInsert()
		if _, err := PrepareRunInsert(run); err != nil {
			b.Fatal(err)
		}
	}
}

// The statement text a run gets is the one built once for its guards, for each of
// the four flag combinations.
func TestRunInsertSQLMemoMatchesTheBuilder(t *testing.T) {
	for _, tc := range []struct {
		name        string
		key         string
		spawned     bool
		guards      int
		wantGuards  []string
		wantMissing []string
	}{
		{"plain", "", false, 0, nil, []string{runInsertIdempotencyGuard, runInsertParentDeadlineGuard}},
		{"keyed", "key-1", false, runInsertKeyed, []string{runInsertIdempotencyGuard}, []string{runInsertParentDeadlineGuard}},
		{"spawned", "", true, runInsertSpawned, []string{runInsertParentDeadlineGuard}, []string{runInsertIdempotencyGuard}},
		{"keyed and spawned", "key-1", true, runInsertKeyed | runInsertSpawned, []string{runInsertIdempotencyGuard, runInsertParentDeadlineGuard}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := benchRunForInsert()
			run.IdempotencyKey = tc.key
			if tc.spawned {
				run.ParentRunID = "01a254fe-305f-716d-add0-fbddaf2d5252"
				run.TriggeredBy = domain.TriggerSpawn
			}
			insert, err := PrepareRunInsert(run)
			require.NoError(t, err)
			require.Equal(t, runInsertStatements[tc.guards].sql, insert.SQL)
			for _, guard := range tc.wantGuards {
				require.Contains(t, insert.SQL, guard)
			}
			for _, missing := range tc.wantMissing {
				require.NotContains(t, insert.SQL, missing)
			}
		})
	}
}
