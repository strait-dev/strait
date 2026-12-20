//go:build integration

package rest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/ratelimit"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const supportGrantsPath = "/v2/support-grants"

// supportGrants is a project with an admin who is signed in, and its debug bundles.
type supportGrants struct {
	*bundleReader
	admin  http.Header
	issuer sessIssuer
	sent   int
}

func newSupportGrants(t *testing.T) *supportGrants {
	t.Helper()
	ctx := context.Background()
	g := &supportGrants{bundleReader: newBundleReader(t), issuer: newSessIssuer(t)}
	signing, err := store.DeriveAuditSigningKey("support-grants")
	require.NoError(t, err)
	served, ok := g.api.srv.store.(*store.Queries)
	require.True(t, ok)
	served.SetAuditSigningKey(signing)
	g.api.srv.sessions = newSessionVerifier(&config.Config{
		SessionJWKSURL: g.issuer.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
	})
	require.NoError(t, g.api.admin.SeedProjectSystemRoles(ctx, g.mine))
	rec := g.api.internal(http.MethodPut, "/v2/instance/organizations/"+g.myOrg+"/members/"+sessTestUser, "", memberBody("member"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	g.setRole(t, `["*"]`)
	g.admin = http.Header{}
	g.admin.Set("Authorization", "Bearer "+g.issuer.sign(t, time.Now(), g.mine))
	g.admin.Set("X-Project-Id", g.mine)
	return g
}

// read sends a request from an address of its own, because the create route counts each address for a minute.
func (g *supportGrants) read(caller http.Header, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header = caller.Clone()
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	g.sent++
	req.RemoteAddr = fmt.Sprintf("10.0.%d.%d:4000", g.sent/256, g.sent%256)
	rec := httptest.NewRecorder()
	publicidtest.Customer(g.api.srv).ServeHTTP(rec, req)
	return rec
}

// setRole gives the signed-in person one role with permissions, past the API.
func (g *supportGrants) setRole(t *testing.T, permissions string) {
	t.Helper()
	g.exec(t, `DELETE FROM project_member_roles WHERE project_id = $1 AND user_id = $2`, g.mine, sessTestUser)
	g.exec(t, `WITH role AS (
			INSERT INTO project_roles (project_id, name, permissions) VALUES ($1, $3, ARRAY(SELECT jsonb_array_elements_text($4::jsonb))) RETURNING id
		) INSERT INTO project_member_roles (project_id, user_id, role_id) SELECT $1, $2, id FROM role`,
		g.mine, sessTestUser, domain.NewIDString(), permissions)
}

func (g *supportGrants) create(t *testing.T, body string) (grant CreateSupportGrantResponse, caller http.Header) {
	t.Helper()
	rec := g.read(g.admin, http.MethodPost, supportGrantsPath, body)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &grant))
	return grant, supportCaller(grant.Key)
}

func supportCaller(key string) http.Header {
	caller := http.Header{}
	caller.Set("Authorization", "Bearer "+key)
	return caller
}

// open makes a grant of an hour and proves that it opens the bundle of the project's own run. Each refusal below
// starts from a grant that worked.
func (g *supportGrants) open(t *testing.T) (CreateSupportGrantResponse, http.Header) {
	t.Helper()
	grant, caller := g.create(t, `{"name":"ticket 41","expires_in_secs":3600}`)
	rec := g.get(caller, g.own["run"])
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	return grant, caller
}

func (g *supportGrants) entries(t *testing.T, action string) int {
	t.Helper()
	return g.api.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = $2`, g.mine, action)
}

// limited puts the limits of Redis in front of the bundle route, which the test API has none of.
func (g *supportGrants) limited(t *testing.T) {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	limiter, lockout := g.api.srv.rateLimiter, g.api.srv.authLimiter
	g.api.srv.rateLimiter, g.api.srv.authLimiter = ratelimit.NewRedisRateLimiter(rdb, true), ratelimit.NewAuthLimiter(rdb, true)
	t.Cleanup(func() { g.api.srv.rateLimiter, g.api.srv.authLimiter = limiter, lockout })
}

// refused asserts that caller gets for runID what the holder of an open grant gets for a run that does not exist,
// and that no read was recorded.
func (g *supportGrants) refused(t *testing.T, caller http.Header, runID string) {
	t.Helper()
	// The grant that compares is taken away again, so that the project does not reach its limit of them.
	grant, opened := g.create(t, `{"name":"compare","expires_in_secs":3600}`)
	defer g.exec(t, `DELETE FROM support_grants WHERE id = $1`, grant.ID)
	before, missing := g.entries(t, domain.AuditActionSupportBundleRead), domain.NewIDString()
	want, got := g.get(opened, missing), g.get(caller, runID)
	assert.Equal(t, http.StatusNotFound, got.Code, got.Body.String())
	assert.Equal(t, g.answer(want, missing), g.answer(got, runID))
	assert.Equal(t, before, g.entries(t, domain.AuditActionSupportBundleRead), "a refused read is no read")
}

func TestSupportGrantOpensOnlyBundles(t *testing.T) {
	ctx := context.Background()
	g := newSupportGrants(t)
	grant, caller := g.open(t)

	t.Run("DBG-036 a grant opens every kind of run of its project", func(t *testing.T) {
		for _, kind := range []string{"run", "pipelineRun", "workflowRun"} {
			rec := g.get(caller, g.own[kind])
			assert.Equal(t, http.StatusOK, rec.Code, "%s: %s", kind, rec.Body.String())
		}
	})

	t.Run("DBG-036 every other route and every write refuses the key", func(t *testing.T) {
		g.exec(t, `UPDATE support_grants SET values_allowed = true WHERE id = $1`, grant.ID)
		defer g.exec(t, `UPDATE support_grants SET values_allowed = false WHERE id = $1`, grant.ID)
		walked := 0
		for _, route := range g.routes(t) {
			if route.pattern == "/v2/runs/{run_id}/debug-bundle" {
				continue
			}
			path := tenancyParam.ReplaceAllStringFunc(route.pattern, func(token string) string {
				return g.tenancyRoute(route.pattern, strings.Trim(token, "{}"), g.own, g.mine, g.myOrg)
			}) + g.query(route.pattern)
			body := g.body(route.method, route.pattern)
			// The sender of the sweep stops a route that streams.
			got := g.hiddenRuns.read(caller, route.method, path, body).Code
			anonymous := g.hiddenRuns.read(http.Header{}, route.method, path, body).Code
			if anonymous != http.StatusUnauthorized {
				// A route that needs no sign-in, such as a device code request, answers everyone alike.
				assert.Equal(t, anonymous, got, "%s", route)
				continue
			}
			walked++
			assert.Equal(t, http.StatusUnauthorized, got, "%s lets a support key in", route)
		}
		assert.Greater(t, walked, 200, "the walk finds the routes of the API")
	})

	t.Run("DBG-036 a write on the bundle route is refused", func(t *testing.T) {
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
			assert.Equal(t, http.StatusUnauthorized, g.read(caller, method, "/v2/runs/"+g.own["run"]+"/debug-bundle", "").Code, method)
		}
	})

	t.Run("DBG-036 the key is worth nothing as the internal secret, an API key hash or a worker key", func(t *testing.T) {
		header := http.Header{}
		header.Set("X-Internal-Secret", grant.Key)
		header.Set("X-Project-Id", g.mine)
		assert.Equal(t, http.StatusUnauthorized, g.get(header, g.own["run"]).Code)
		// The worker gateway and the API look a key up by this hash.
		_, err := g.api.admin.GetAPIKeyByHash(ctx, crypto.HashAPIKey(grant.Key))
		require.ErrorIs(t, err, store.ErrAPIKeyNotFound)
		// An API key is no support key either.
		apiKey := strings.TrimPrefix(g.key.Get("Authorization"), "Bearer ")
		_, err = g.api.admin.GetOpenSupportGrantByHash(ctx, crypto.HashToken(crypto.TokenKindSupportKey, apiKey))
		require.ErrorIs(t, err, store.ErrSupportGrantNotFound)
	})

	t.Run("DBG-036 headers of other callers add nothing to the key", func(t *testing.T) {
		mixed := caller.Clone()
		mixed.Set("X-Internal-Secret", "test-secret-value")
		mixed.Set("X-Project-Id", g.theirs)
		g.refused(t, mixed, g.ids["run"])
	})
}

func TestSupportGrantRefusals(t *testing.T) {
	g := newSupportGrants(t)

	t.Run("DBG-036 an expired grant opens nothing, also one that was read a moment ago", func(t *testing.T) {
		grant, caller := g.open(t)
		g.exec(t, `UPDATE support_grants SET created_at = now() - interval '2 hours', expires_at = clock_timestamp() WHERE id = $1`, grant.ID)
		g.refused(t, caller, g.own["run"])
	})
	t.Run("DBG-036 a revoked grant opens nothing from the next read on", func(t *testing.T) {
		grant, caller := g.open(t)
		rec := g.read(g.admin, http.MethodDelete, supportGrantsPath+"/"+grant.ID, "")
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		g.refused(t, caller, g.own["run"])
		again := g.read(g.admin, http.MethodDelete, supportGrantsPath+"/"+grant.ID, "")
		assert.Equal(t, http.StatusNotFound, again.Code, "a grant is revoked once")
	})
	t.Run("DBG-036 a run of another project is not found, whatever its kind", func(t *testing.T) {
		_, caller := g.open(t)
		for _, kind := range []string{"run", "pipelineRun", "workflowRun"} {
			g.refused(t, caller, g.ids[kind])
		}
	})
	t.Run("DBG-036 a hidden dead letter is not found", func(t *testing.T) {
		_, caller := g.open(t)
		hidden := g.run(t, nil)
		g.exec(t, `UPDATE runs SET state = 'dead_letter', failure_reason = 'job_error', finished_at = now(), visible_until = now() WHERE id = $1`, hidden.ID)
		g.refused(t, caller, hidden.ID)
	})
	t.Run("DBG-036 a grant of one environment opens the runs of that one only", func(t *testing.T) {
		other, here, elsewhere, nowhere := domain.NewIDString(), g.run(t, nil), g.run(t, nil), g.run(t, nil)
		g.exec(t, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, 'other', 'other')`, other, g.mine)
		g.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, here.ID, g.own["env"])
		g.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, elsewhere.ID, other)
		g.exec(t, `UPDATE runs SET environment_id = NULL WHERE id = $1`, nowhere.ID)
		_, caller := g.create(t, `{"name":"one","expires_in_secs":3600,"environment_id":"`+g.own["env"]+`"}`)
		rec := g.get(caller, here.ID)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		g.refused(t, caller, elsewhere.ID)
		g.refused(t, caller, nowhere.ID)

		pipelineRun := g.own["pipelineRun"]
		for environment, opens := range map[any]bool{g.own["env"]: true, other: false, nil: false} {
			g.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, pipelineRun, environment)
			if opens {
				assert.Equal(t, http.StatusOK, g.get(caller, pipelineRun).Code)
				continue
			}
			g.refused(t, caller, pipelineRun)
		}
	})
	t.Run("DBG-036 a key that is unknown, cut short or malformed opens nothing", func(t *testing.T) {
		grant, _ := g.open(t)
		for name, key := range map[string]string{
			"unknown": domain.SupportKeyTag + strings.Repeat("a", 64), "short": grant.Key[:len(grant.Key)-1], "long": grant.Key + "a",
			"empty": domain.SupportKeyTag, "not hex": domain.SupportKeyTag + strings.Repeat("z", 64), "upper case": domain.SupportKeyTag + strings.ToUpper(grant.Key[len(domain.SupportKeyTag):]),
			"hash": domain.SupportKeyTag + crypto.HashToken(crypto.TokenKindSupportKey, grant.Key), "prefix": grant.KeyPrefix,
		} {
			t.Run(name, func(t *testing.T) {
				g.refused(t, supportCaller(key), g.own["run"])
			})
		}
	})
	t.Run("DBG-036 the internal secret opens no bundle, with or without a project and a person", func(t *testing.T) {
		project := http.Header{}
		project.Set("X-Internal-Secret", "test-secret-value")
		alone := project.Clone()
		project.Set("X-Project-Id", g.mine)
		person := project.Clone()
		person.Set("X-Actor-Id", sessTestUser)
		for name, caller := range map[string]http.Header{"alone": alone, "project": project, "project and person": person} {
			missing := domain.NewIDString()
			rec := g.get(caller, g.own["run"])
			assert.Equal(t, http.StatusNotFound, rec.Code, name)
			assert.Equal(t, g.answer(g.get(caller, missing), missing), g.answer(rec, g.own["run"]), name)
		}
	})
	t.Run("DBG-036 guesses of a key lock the address out, and a grant has a limit of its own", func(t *testing.T) {
		_, caller := g.open(t)
		g.limited(t)
		codes := map[int]int{}
		for range supportReadsPerMinute + 2 {
			codes[g.get(caller, domain.NewIDString()).Code]++
		}
		assert.Equal(t, map[int]int{http.StatusNotFound: supportReadsPerMinute, http.StatusTooManyRequests: 2}, codes)

		_, other := g.create(t, `{"name":"other","expires_in_secs":3600}`)
		require.Equal(t, http.StatusOK, g.get(other, g.own["run"]).Code, "another grant has its own limit")
		for range ratelimit.DefaultAuthThresholds[0].Failures {
			g.get(supportCaller(domain.SupportKeyTag+strings.Repeat("a", 64)), g.own["run"])
		}
		assert.Equal(t, http.StatusTooManyRequests, g.get(other, g.own["run"]).Code)
	})
	t.Run("DBG-036 a deleted environment ends its grants and does not widen them", func(t *testing.T) {
		gone := domain.NewIDString()
		g.exec(t, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, 'gone', 'gone')`, gone, g.mine)
		_, caller := g.create(t, `{"name":"gone","expires_in_secs":3600,"environment_id":"`+gone+`"}`)
		g.exec(t, `DELETE FROM environments WHERE id = $1`, gone)
		g.refused(t, caller, g.own["run"])
	})
	t.Run("DBG-036 a deleted project ends its grants", func(t *testing.T) {
		_, caller := g.open(t)
		missing := domain.NewIDString()
		want := g.answer(g.get(caller, missing), missing)
		g.exec(t, `UPDATE projects SET deleted_at = now() WHERE id = $1`, g.mine)
		defer g.exec(t, `UPDATE projects SET deleted_at = NULL WHERE id = $1`, g.mine)
		rec := g.get(caller, g.own["run"])
		assert.Equal(t, want, g.answer(rec, g.own["run"]))
	})
}

func TestSupportGrantCreate(t *testing.T) {
	g := newSupportGrants(t)
	const body = `{"name":"ticket 41","expires_in_secs":259200}`
	count := func() int { return g.api.count(t, `SELECT count(*) FROM support_grants WHERE created_by <> 'u'`) }

	t.Run("DBG-036 an admin makes a grant of at most 72 hours and sees its key once", func(t *testing.T) {
		grant, _ := g.create(t, body)
		assert.Regexp(t, `^strait_support_[0-9a-f]{64}$`, grant.Key)
		assert.False(t, grant.ValuesAllowed, "values are hidden when the admin says nothing")
		assert.Equal(t, 72*time.Hour, grant.ExpiresAt.Sub(grant.CreatedAt))
		assert.Equal(t, sessTestUser, grant.CreatedBy)

		list := g.read(g.admin, http.MethodGet, supportGrantsPath, "")
		require.Equal(t, http.StatusOK, list.Code, list.Body.String())
		assert.Contains(t, list.Body.String(), grant.ID)
		assert.NotContains(t, list.Body.String(), grant.Key)
		assert.NotContains(t, list.Body.String(), "key_hash")
		secret := grant.Key[len(domain.SupportKeyTag):]
		plain := sha256.Sum256([]byte(grant.Key))
		for _, stored := range []string{secret, hex.EncodeToString(plain[:])} {
			assert.Zero(t, g.api.count(t, `SELECT count(*) FROM support_grants g WHERE g::text LIKE '%' || $1 || '%'`, stored))
			assert.Zero(t, g.api.count(t, `SELECT count(*) FROM record_entries e WHERE e::text LIKE '%' || $1 || '%'`, stored))
		}
	})
	t.Run("DBG-036 a grant that is too long, endless or unnamed is refused", func(t *testing.T) {
		before := count()
		for _, refused := range []string{
			`{"name":"a","expires_in_secs":262800}`, `{"name":"a","expires_in_secs":0}`, `{"name":"a","expires_in_secs":-1}`,
			`{"name":"a"}`, `{"expires_in_secs":3600}`, `{"name":"` + strings.Repeat("a", 256) + `","expires_in_secs":3600}`,
		} {
			rec := g.read(g.admin, http.MethodPost, supportGrantsPath, refused)
			assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, rec.Code, refused)
		}
		assert.Equal(t, before, count())
		_, err := g.api.db.Pool.Exec(context.Background(), `UPDATE support_grants SET expires_at = created_at + interval '73 hours'`)
		require.Error(t, err, "the database holds the limit too")
	})
	t.Run("DBG-036 nobody but a signed-in admin makes a grant", func(t *testing.T) {
		before := count()
		// The staff that the grant is for hold the internal secret, and can name any person with it.
		forged := http.Header{}
		forged.Set("X-Internal-Secret", "test-secret-value")
		forged.Set("X-Project-Id", g.mine)
		forged.Set("X-Actor-Id", sessTestUser)
		forged.Set("X-Actor-Type", "user")
		for name, caller := range map[string]http.Header{
			"internal secret": forged, "api key": g.key, "environment key": g.apiKey(t, `["runs:read"]`, g.own["env"]),
		} {
			assert.Equal(t, http.StatusForbidden, g.read(caller, http.MethodPost, supportGrantsPath, body).Code, name)
		}
		g.setRole(t, `["api-keys:manage","rbac:manage","projects:manage","runs:read"]`)
		defer g.setRole(t, `["*"]`)
		assert.Equal(t, http.StatusForbidden, g.read(g.admin, http.MethodPost, supportGrantsPath, body).Code, "a person who is no admin")
		assert.Equal(t, before, count())
	})
	t.Run("DBG-036 an admin of one project makes no grant in another", func(t *testing.T) {
		theirs := g.admin.Clone()
		theirs.Set("X-Project-Id", g.theirs)
		assert.GreaterOrEqual(t, g.read(theirs, http.MethodPost, supportGrantsPath, body).Code, 400)
		rec := g.read(g.admin, http.MethodPost, supportGrantsPath, `{"name":"a","expires_in_secs":3600,"environment_id":"`+g.ids["env"]+`"}`)
		assert.Equal(t, http.StatusNotFound, rec.Code, "an environment of another project")
		rec = g.read(g.admin, http.MethodDelete, supportGrantsPath+"/"+g.ids["supportGrant"], "")
		assert.Equal(t, http.StatusNotFound, rec.Code)
	})
}

func TestSupportGrantRecord(t *testing.T) {
	ctx := context.Background()
	g := newSupportGrants(t)
	run := g.run(t, func(r *domain.JobRun) {
		r.Payload = json.RawMessage(`{"email":"jane@example.com","token":"sk_live_0123456789abcdefABCDEF"}`)
		r.IdempotencyKey, r.ConcurrencyKey, r.Tags = "order-jane", "customer-jane", map[string]string{"who": "jane"}
	})
	require.NoError(t, g.api.admin.InsertEvent(ctx, &domain.RunEvent{
		RunID: run.ID, Type: domain.EventLog, Level: "info", Message: "hello", Data: json.RawMessage(`{"url":"https://a.test/users/jane"}`),
	}))

	t.Run("DBG-037 the grant, each read and the revoke are one entry each, and a read by the project is none", func(t *testing.T) {
		grant, caller := g.create(t, `{"name":"ticket 42","expires_in_secs":3600}`)
		require.Equal(t, http.StatusOK, g.get(g.key, run.ID).Code)
		assert.Zero(t, g.entries(t, domain.AuditActionSupportBundleRead), "a read by the project")
		for range 2 {
			require.Equal(t, http.StatusOK, g.get(caller, run.ID).Code)
		}
		require.Equal(t, http.StatusNoContent, g.read(g.admin, http.MethodDelete, supportGrantsPath+"/"+grant.ID, "").Code)

		for action, want := range map[string]struct {
			n              int
			actor, subject string
		}{
			domain.AuditActionSupportGrantCreated: {1, sessTestUser, grant.ID},
			domain.AuditActionSupportBundleRead:   {2, "support:" + grant.ID, run.ID},
			domain.AuditActionSupportGrantRevoked: {1, sessTestUser, grant.ID},
		} {
			assert.Equal(t, want.n, g.entries(t, action), action)
			assert.Equal(t, want.n, g.api.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = $2 AND actor_id = $3 AND subject_id = $4`,
				g.mine, action, want.actor, want.subject), action)
		}
	})

	t.Run("DBG-037 a read that cannot be recorded is refused and gives nothing out", func(t *testing.T) {
		_, caller := g.open(t)
		before := g.entries(t, domain.AuditActionSupportBundleRead)
		g.exec(t, `REVOKE INSERT ON record_entries FROM strait_app`)
		defer g.exec(t, `GRANT INSERT ON record_entries TO strait_app`)
		rec := g.get(caller, run.ID)
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.NotContains(t, rec.Body.String(), "read_at")
		assert.Equal(t, before, g.entries(t, domain.AuditActionSupportBundleRead))
		assert.Equal(t, http.StatusOK, g.get(g.key, run.ID).Code, "the project reads its bundle still")
	})

	t.Run("DBG-037 a grant or a revoke that cannot be recorded does not happen", func(t *testing.T) {
		grant, _ := g.open(t)
		grants := func() int { return g.api.count(t, `SELECT count(*) FROM support_grants WHERE project_id = $1`, g.mine) }
		before := grants()
		g.exec(t, `REVOKE INSERT ON record_entries FROM strait_app`)
		defer g.exec(t, `GRANT INSERT ON record_entries TO strait_app`)
		rec := g.read(g.admin, http.MethodPost, supportGrantsPath, `{"name":"a","expires_in_secs":3600}`)
		assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		assert.NotContains(t, rec.Body.String(), domain.SupportKeyTag)
		assert.Equal(t, before, grants())
		assert.Equal(t, http.StatusInternalServerError, g.read(g.admin, http.MethodDelete, supportGrantsPath+"/"+grant.ID, "").Code)
		assert.Zero(t, g.api.count(t, `SELECT count(*) FROM support_grants WHERE id = $1 AND revoked_at IS NOT NULL`, grant.ID))
	})

	t.Run("DBG-036 a grant that is revoked while the bundle is read gives nothing out", func(t *testing.T) {
		grant, caller := g.open(t)
		// The revoke holds the grant and is not committed, so the read finds it open when it starts.
		tx, err := g.api.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `UPDATE support_grants SET revoked_at = now() WHERE id = $1`, grant.ID)
		require.NoError(t, err)
		before := g.entries(t, domain.AuditActionSupportBundleRead)
		var rec *httptest.ResponseRecorder
		reading := tasks.New(t)
		reading.Go(func() { rec = g.get(caller, run.ID) })
		require.Eventually(t, func() bool {
			return g.api.count(t, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%FROM support_grants%'`) == 1
		}, 10*time.Second, 10*time.Millisecond, "the read waits for the revoke")
		require.NoError(t, tx.Commit(ctx))
		reading.Wait()
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.NotContains(t, rec.Body.String(), "read_at")
		assert.Equal(t, before, g.entries(t, domain.AuditActionSupportBundleRead))
	})

	t.Run("DBG-036 support gets hashes unless the admin allowed values, and secrets never", func(t *testing.T) {
		_, hashes := g.create(t, `{"name":"a","expires_in_secs":3600}`)
		_, values := g.create(t, `{"name":"a","expires_in_secs":3600,"values_allowed":true}`)
		hidden := g.get(hashes, run.ID)
		require.Equal(t, http.StatusOK, hidden.Code, hidden.Body.String())
		assert.NotContains(t, hidden.Body.String(), "jane")
		assert.Contains(t, hidden.Body.String(), "hmac-sha256:")

		shown := g.get(values, run.ID)
		require.Equal(t, http.StatusOK, shown.Code, shown.Body.String())
		for _, value := range []string{"jane@example.com", "order-jane", "customer-jane", `"who":"jane"`, "https://a.test/users/jane"} {
			assert.Contains(t, shown.Body.String(), value)
		}
		for name, rec := range map[string]*httptest.ResponseRecorder{"hashes": hidden, "values": shown} {
			assert.NotContains(t, rec.Body.String(), "sk_live_", name)
		}
		for _, query := range []string{"?values_allowed=true", "?reader=project"} {
			rec := g.read(hashes, http.MethodGet, "/v2/runs/"+run.ID+"/debug-bundle"+query, "")
			assert.NotContains(t, rec.Body.String(), "jane", query)
		}
	})

	t.Run("DBG-036 a suspended project can still revoke", func(t *testing.T) {
		grant, _ := g.open(t)
		rec := g.api.internal(http.MethodPost, "/v2/instance/projects/"+g.mine+"/suspend", g.mine, `{"reason":"r"}`)
		require.Less(t, rec.Code, 300, rec.Body.String())
		revoke := g.read(g.admin, http.MethodDelete, supportGrantsPath+"/"+grant.ID, "")
		assert.Equal(t, http.StatusNoContent, revoke.Code, revoke.Body.String())
	})
}
