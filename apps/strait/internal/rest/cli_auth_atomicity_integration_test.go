//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// TestApproveDeviceCodeRaceNoOrphans_ACC071 drives the canonical race the
// fix is designed to prevent: two callers approve the same user_code at
// the same time, each writing an api_keys row inside the same transaction
// that approves the device code. Real Postgres serializes the two
// transactions; whichever loses the UPDATE-with-status='pending' filter
// gets ErrDeviceCodeNotFound and the surrounding tx must roll back its
// CreateAPIKey insert. After the race finishes, exactly one api_keys row
// must remain for the project.
func TestApproveDeviceCodeRaceNoOrphans_ACC071(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-cli-auth")
	require.NoError(
		t,
		err)

	t.Cleanup(func() { tdb.Cleanup(context.Background()) })

	q := store.New(tdb.Pool)
	q.SetSecretEncryptionKey("test-device-flow-key")
	require.NoError(
		t,
		tdb.CleanTables(ctx))

	var (
		userCode  = "RACE1234"
		projectID = testutil.ID("proj-fix-07-race")
	)
	deviceCode := uuid.Must(uuid.NewV7()).String()
	require.NoError(
		t,
		q.CreateDeviceCode(ctx, deviceCode,
			userCode,

			"", []string{}, time.Now().
				UTC().Add(15*time.Minute)))

	approveOnce := func(label string) error {
		return store.WithTx(ctx, tdb.Pool, func(txq *store.Queries) error {
			txq.SetSecretEncryptionKey("test-device-flow-key")
			rawKey, err := generateAPIKey()
			if err != nil {
				return err
			}
			apiKey := &domain.APIKey{
				ID:        uuid.Must(uuid.NewV7()).String(),
				ProjectID: projectID,
				Name:      "CLI race " + label,
				KeyHash:   hashAPIKey(rawKey),
				KeyPrefix: rawKey[:12],
				Scopes:    domain.CLIDefaultPermissions(),
			}
			if err := txq.CreateAPIKey(ctx, apiKey); err != nil {
				return err
			}
			return txq.ApproveDeviceCodeByUserCode(ctx, userCode, apiKey.ID, rawKey, projectID, domain.CLIDefaultPermissions())
		})
	}

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		errsOK int
		errsNG int
	)
	wg.Add(2)
	for i := range 2 {
		label := []string{"a", "b"}[i]
		concWG.Go(func() {
			defer wg.Done()
			err := approveOnce(label)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				errsOK++
			} else {
				errsNG++
			}
		})
	}
	wg.Wait()
	require.Equal(t, 1, errsOK)
	require.Equal(t, 1, errsNG)

	var keyCount int
	require.NoError(
		t,
		tdb.Pool.
			QueryRow(
				ctx, `SELECT COUNT(*) FROM api_keys WHERE project_id = $1`,

				projectID).Scan(&keyCount))
	require.Equal(t, 1, keyCount)

	var approvedCount int
	require.NoError(
		t,
		tdb.Pool.
			QueryRow(
				ctx, `SELECT COUNT(*) FROM cli_device_codes WHERE user_code = $1 AND status = 'approved'`,

				userCode).Scan(&approvedCount))
	require.Equal(t, 1, approvedCount)
}

// The CLI asks for a code before it knows a project, a signed-in user approves
// it for one, and the CLI collects the key once.
func TestCLIDeviceFlow(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	st.SetSecretEncryptionKey("test-device-flow-key")
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-cli-device-flow")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-cli-device-flow", Name: "cli device flow"}))

	serve := func(r *http.Request) (int, map[string]any) {
		w := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(w, r)
		var body map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body), w.Body.String())
		return w.Code, body
	}
	public := func(path, body string) *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		return r
	}

	status, issued := serve(public("/v2/device-codes", "{}"))
	require.Equal(t, http.StatusCreated, status, issued)
	deviceCode, _ := issued["device_code"].(string)
	userCode, _ := issued["user_code"].(string)
	require.NotEmpty(t, deviceCode)
	require.NotEmpty(t, userCode)

	pending, err := st.GetDeviceCodeByUserCode(ctx, userCode)
	require.NoError(t, err)
	assert.Empty(t, pending.ProjectID, "a code no one approved belongs to no project")
	var unassigned bool
	require.NoError(t, db.Pool.QueryRow(ctx,
		`SELECT project_id IS NULL FROM cli_device_codes WHERE user_code = $1`, userCode).Scan(&unassigned))
	assert.True(t, unassigned, "the stored row must name no project")

	poll := `{"grant_type":"device_code","device_code":"` + deviceCode + `"}`
	status, body := serve(public("/v2/device-codes/token", poll))
	require.Equal(t, http.StatusBadRequest, status, body)
	assert.Equal(t, "authorization_pending", body["error"])

	status, body = serve(authedProjectRequest(http.MethodPost, "/v2/device-codes/approve",
		`{"user_code":"`+userCode+`","project_id":"`+projectID+`"}`, projectID))
	require.Equal(t, http.StatusOK, status, body)

	status, body = serve(public("/v2/device-codes/token", poll))
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, projectID, body["project_id"])
	assert.NotEmpty(t, body["api_key"])

	status, body = serve(public("/v2/device-codes/token", poll))
	require.Equal(t, http.StatusBadRequest, status, body)
	assert.Equal(t, "token_already_exchanged", body["error"])
}
