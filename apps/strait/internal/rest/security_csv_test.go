package rest

import (
	"context"
	"encoding/csv"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// secCSVFormulas are cells a spreadsheet would run as a formula, including
// the shapes that hide the trigger behind an invisible character.
var secCSVFormulas = []string{
	"=HYPERLINK(\"https://evil.example\",\"click\")",
	"+cmd|' /C calc'!A0",
	"-2+3",
	"@SUM(1+1)",
	"\u200b=1+1",
	"\ufeff@x",
	"\t=1+1",
	"\r=1+1",
}

// secCSVRisky reports whether a spreadsheet would treat the cell as a formula.
func secCSVRisky(cell string) bool {
	for _, r := range cell {
		switch {
		case r == '\'' && cell == "":
			return false
		case r == '\u200b', r == '\ufeff', r == '\u200e', r == '\u200f', r == '\u00ad', r == ' ':
			continue
		case r == '=', r == '+', r == '-', r == '@', r == '\t', r == '\r':
			return true
		default:
			return false
		}
	}
	return false
}

// TestSecurityCSVExports checks that no CSV export writes a cell a
// spreadsheet would execute, for every export route that writes CSV.
//
//nolint:tparallel // the cases replace the functions of one store.
func TestSecurityCSVExports(t *testing.T) {
	t.Parallel()

	srv, st := newSecSecretsServer(t)
	from := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)
	to := time.Now().UTC().Format(time.RFC3339)

	cells := func(t *testing.T, body string) [][]string {
		t.Helper()
		rows, err := csv.NewReader(strings.NewReader(body)).ReadAll()
		require.NoError(t, err, body)
		return rows
	}

	//nolint:paralleltest // the cases replace the functions of one store.
	t.Run("SEC-042 the runs export escapes formula cells", func(t *testing.T) {
		st.StreamRunsFunc = func(_ context.Context, _ string, _, _ time.Time, fn func(*domain.JobRun) error) error {
			for _, f := range secCSVFormulas {
				if err := fn(&domain.JobRun{ID: f, JobID: f, Status: domain.RunStateName(f), TriggeredBy: f, Error: f, CreatedAt: time.Now()}); err != nil {
					return err
				}
			}
			return nil
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, secSweepRequest(http.MethodGet, "/v2/runs/export?format=csv&from="+from+"&to="+to, secSweepOwner, ""))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		rows := cells(t, w.Body.String())
		require.Len(t, rows, len(secCSVFormulas)+1)
		for _, row := range rows[1:] {
			for _, cell := range row {
				assert.False(t, secCSVRisky(cell), "cell %q would run as a formula", cell)
			}
		}
	})

	//nolint:paralleltest // the cases replace the functions of one store.
	t.Run("SEC-042 the audit export escapes formula cells", func(t *testing.T) {
		st.GetRecordHeadFunc = auditTestRecordHead
		st.StreamAuditEventsFunc = func(_ context.Context, _ string, _ store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
			for _, f := range secCSVFormulas {
				if err := fn(&domain.AuditEvent{ID: f, ProjectID: secSweepOwner, ActorID: f, ActorType: f, Action: f, ResourceType: f, ResourceID: f, RemoteIP: f, UserAgent: f, RequestID: f, TraceID: f, CreatedAt: time.Now()}); err != nil {
					return err
				}
			}
			return nil
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, secSweepRequest(http.MethodGet, "/v2/audit-events/export?format=csv&from="+from+"&to="+to, secSweepOwner, ""))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		rows := cells(t, w.Body.String())
		require.Len(t, rows, len(secCSVFormulas)+1)
		for _, row := range rows[1:] {
			for _, cell := range row {
				assert.False(t, secCSVRisky(cell), "cell %q would run as a formula", cell)
			}
		}
	})

	//nolint:paralleltest // the cases replace the functions of one store.
	t.Run("SEC-042 the checker flags an unescaped formula", func(t *testing.T) {
		for _, f := range secCSVFormulas {
			assert.True(t, secCSVRisky(f), "%q must be flagged", f)
			assert.False(t, secCSVRisky(sanitizeCSVCell(f)), "%q must be safe once escaped", f)
		}
	})
}
