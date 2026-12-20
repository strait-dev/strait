//go:build integration

package rest

import (
	"encoding/hex"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// SEC-040: after workflow runs that were signed, called, saved and parked, no column of any table holds the signing
// secret of the endpoint, the key that seals it, the key that signs run tokens, or a run token: the rows keep
// references and sealed values only.
func TestStepJournalAndResultsHoldNoSecrets_SEC040(t *testing.T) {
	a := newBigInputAPIOn(t, false)

	done := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":{"n":1}}`),
		http.StatusCreated)
	a.runOnce(t, done.ID)
	a.invokeInput = `{"child":"input"}`
	parent := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.parent+"/trigger", `{"payload":{}}`),
		http.StatusCreated)
	a.call(t, parent.ID, domain.RunStateWaiting)

	// A run token is a JWT, which opens with the base64 of its header.
	secrets := map[string]string{
		"signing secret of the endpoint": bigInputSecret,
		"key that seals secrets":         "big-input-secret-encryption-key0",
		"key that signs run tokens":      testJWTSigningKey,
		"run token":                      "eyJhbGciOi",
	}
	var tables []string
	rows, err := a.db.Pool.Query(t.Context(), `SELECT tablename FROM pg_tables WHERE schemaname = 'public'`)
	require.NoError(t, err)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	rows.Close()
	require.NotEmpty(t, tables)

	scanned := 0
	for _, table := range tables {
		for what, secret := range secrets {
			// A binary column prints as hex, so the secret is looked for in both forms.
			var hits int
			err := a.db.Pool.QueryRow(t.Context(), fmt.Sprintf(
				`SELECT count(*) FROM %q t WHERE t::text LIKE '%%' || $1 || '%%' OR t::text LIKE '%%' || $2 || '%%'`, table),
				secret, hex.EncodeToString([]byte(secret))).Scan(&hits)
			require.NoError(t, err, table)
			assert.Zero(t, hits, "%s is in a row of %s", what, table)
		}
		scanned++
	}
	assert.Greater(t, scanned, 20, "the scan covered the tables of the schema")
	var journal int
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_waits WHERE run_id = $1`, parent.ID).Scan(&journal))
	assert.Positive(t, journal, "the scan ran after the journal had rows")
	// The scan finds what a row holds: the project id is in a row of its table.
	var control int
	require.NoError(t, a.db.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM projects t WHERE t::text LIKE '%' || $1 || '%'`, a.project).Scan(&control))
	assert.Equal(t, 1, control, "the scan reads the text of a row")
}
