//go:build integration

package rest

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// createDeployment sends a deployment whose manifest is raw JSON.
func (a bundleAPI) createDeployment(key, label, format, manifest string, more ...string) *httptest.ResponseRecorder {
	body := fmt.Sprintf(`{"project_id":%q,"environment":%q,"runtime":"node","artifact_uri":"https://example.com/app.tgz","manifest_format":%q,"manifest":%s%s}`,
		a.project, label, format, manifest, strings.Join(more, ""))
	return a.bearer(http.MethodPost, "/v2/deployments", key, body)
}

func (a bundleAPI) moveDeployment(key, id, action, label string) *httptest.ResponseRecorder {
	return a.bearer(http.MethodPost, "/v2/deployments/"+id+"/"+action, key, fmt.Sprintf(`{"project_id":%q,"environment":%q}`, a.project, label))
}

// finalized is the id of a new deployment that is ready to be promoted.
func (a bundleAPI) finalized(t *testing.T, label, format, manifest string) string {
	t.Helper()
	created := answered[DeploymentResponse](t, a.createDeployment(a.owner, label, format, manifest), http.StatusCreated)
	body := fmt.Sprintf(`{"project_id":%q,"environment":%q,"manifest_checksum":%q}`, a.project, label, created.ManifestChecksum)
	answered[DeploymentResponse](t, a.bearer(http.MethodPost, "/v2/deployments/"+created.ID+"/finalize", a.owner, body), http.StatusOK)
	return created.ID
}

func (a bundleAPI) promoted(t *testing.T, id, label string) PromotedDeployment {
	t.Helper()
	return answered[PromotedDeployment](t, a.moveDeployment(a.owner, id, "promote", label), http.StatusOK)
}

// deploymentRows is every deployment of the project as the database has it.
func (a bundleAPI) deploymentRows(t *testing.T) string {
	t.Helper()
	var all string
	require.NoError(t, a.db.Pool.QueryRow(context.Background(),
		`SELECT COALESCE(string_agg(t::text, E'\n' ORDER BY t.id), '') FROM deployment_versions t WHERE project_id::text = $1`, a.project).Scan(&all))
	return all
}

// moveRefused moves a deployment that has to stay where it is, and proves that nothing of the project changed.
func (a bundleAPI) moveRefused(t *testing.T, key, id, action, label string, status int) APIError {
	t.Helper()
	rows, deployments := a.rows(t), a.deploymentRows(t)
	answer := answered[ErrorResponse](t, a.moveDeployment(key, id, action, label), status).Error
	require.NotNil(t, answer)
	testutil.AssertEqual(t, rows, a.rows(t))
	assert.Equal(t, deployments, a.deploymentRows(t))
	return *answer
}

func (a bundleAPI) timeoutOfReport(t *testing.T) int {
	t.Helper()
	return a.count(t, `SELECT timeout_secs FROM jobs WHERE project_id::text = $1 AND slug = 'report'`, a.project)
}

const formatBundle, formatJSON = "bundle", "json"

func TestPromoteBundle_BUN076(t *testing.T) {
	a := newBundleAPI(t)
	first := a.finalized(t, "production", formatBundle, fmt.Sprintf(oneJob, 60, `first \ud83d\ude80`))
	assert.Empty(t, a.config(t).Jobs, "a deployment that is not active writes nothing")

	moved := a.promoted(t, first, "production")

	assert.Equal(t, domain.DeploymentVersionStatusPromoted, moved.Status)
	require.NotNil(t, moved.Bundle)
	assert.Equal(t, 1, moved.Bundle.Created)
	config := a.config(t)
	require.Len(t, config.Jobs, 1)
	assert.Equal(t, "first \U0001F680", config.Jobs[0].Description)

	second := a.finalized(t, "production", formatBundle,
		`{"version":"2","resources":{"jobs":[{"slug":"report","name":"Report","endpoint_url":"https://example.com/report","timeout_secs":90}],"job_groups":[{"slug":"added","name":"Added"}]}}`)
	moved = a.promoted(t, second, "production")
	assert.Equal(t, first, moved.ReplacedDeploymentID)
	assert.Equal(t, 90, a.timeoutOfReport(t))

	t.Run("BUN-076 a rollback applies the older bundle and deletes nothing", func(t *testing.T) {
		back := answered[PromotedDeployment](t, a.moveDeployment(a.owner, first, "rollback", "production"), http.StatusOK)
		assert.Equal(t, second, back.RollbackFromDeploymentID)
		require.NotNil(t, back.Bundle)
		assert.Equal(t, 1, back.Bundle.Updated)
		assert.Equal(t, 60, a.timeoutOfReport(t))
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM job_groups WHERE project_id::text = $1 AND slug = 'added'`, a.project))
	})
	t.Run("BUN-076 each move is in the Record and announces the bundle", func(t *testing.T) {
		assert.Equal(t, 2, a.count(t, `SELECT count(*) FROM record_entries WHERE project_id::text = $1 AND action = $2`, a.project, domain.AuditActionDeploymentVersionPromoted))
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM record_entries WHERE project_id::text = $1 AND action = $2 AND data::text LIKE '%bundle%'`, a.project, domain.AuditActionDeploymentVersionRolledBack))
		assert.Equal(t, 3, a.count(t, `SELECT count(*) FROM event_outbox WHERE project_id::text = $1 AND topic = $2`, a.project, domain.BundleAppliedTopic))
	})
	t.Run("BUN-076 an apply on its own moves no deployment", func(t *testing.T) {
		before := a.deploymentRows(t)
		a.apply(t, fmt.Sprintf(oneJob, 75, "by hand"))
		assert.Equal(t, before, a.deploymentRows(t))
	})
	t.Run("BUN-076 a manifest that is no bundle changes no resource", func(t *testing.T) {
		before := a.config(t)
		plain := a.finalized(t, "staging", formatJSON, fmt.Sprintf(oneJob, 99, "looks like a bundle"))
		assert.Nil(t, a.promoted(t, plain, "staging").Bundle)
		testutil.AssertEqual(t, before, a.config(t))
	})
}

func TestPromoteBundleFailure_BUN076(t *testing.T) {
	ctx := context.Background()
	for name, when := range map[string]struct{ table, event, condition string }{
		"the job":            {"jobs", "UPDATE", ""},
		"the bundle event":   {"event_outbox", "INSERT", "WHEN (NEW.topic = 'bundle.applied')"},
		"the Record":         {"record_entries", "INSERT", "WHEN (NEW.action LIKE 'deployment%')"},
		"the deployment row": {"deployment_versions", "UPDATE", "WHEN (NEW.promoted_at IS NOT NULL)"},
	} {
		t.Run("BUN-076 a write of "+name+" fails", func(t *testing.T) {
			a := newBundleAPI(t)
			first := a.finalized(t, "production", formatBundle, fmt.Sprintf(oneJob, 60, "first"))
			second := a.finalized(t, "production", formatBundle, fmt.Sprintf(oneJob, 90, "second"))
			a.promoted(t, first, "production")
			_, err := a.db.Pool.Exec(ctx, `
				CREATE FUNCTION move_refuse() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''disk is full'' USING ERRCODE = ''53100''; END';
				CREATE TRIGGER move_refuse BEFORE `+when.event+` ON `+when.table+` FOR EACH ROW `+when.condition+` EXECUTE FUNCTION move_refuse()`)
			require.NoError(t, err)
			drop := func() {
				_, err := a.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS move_refuse() CASCADE`)
				require.NoError(t, err)
			}
			t.Cleanup(drop)

			rows, deployments := a.rows(t), a.deploymentRows(t)
			rec := a.moveDeployment(a.owner, second, "promote", "production")
			assert.GreaterOrEqual(t, rec.Code, http.StatusInternalServerError, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "disk is full")
			testutil.AssertEqual(t, rows, a.rows(t))
			assert.Equal(t, deployments, a.deploymentRows(t))

			drop()
			a.promoted(t, second, "production")
			assert.Equal(t, 90, a.timeoutOfReport(t), "the same promote works when the fault is gone")
		})
	}
}

func TestRollbackBundleRemovedStep_BUN076(t *testing.T) {
	a := newBundleAPI(t)
	document := func(timeout int, steps string) string {
		return fmt.Sprintf(`{"version":"2","resources":{"jobs":[{"slug":"report","name":"Report","endpoint_url":"https://example.com/report","timeout_secs":%d}],
			"pipelines":[{"slug":"p","name":"P","steps":[%s]}]}}`, timeout, steps)
	}
	one := `{"step_ref":"a","job_slug":"report"}`
	first := a.finalized(t, "production", formatBundle, document(60, one))
	second := a.finalized(t, "production", formatBundle, document(90, one+`,{"step_ref":"b","job_slug":"report","depends_on":["a"]}`))
	a.promoted(t, first, "production")
	a.promoted(t, second, "production")

	answer := a.moveRefused(t, a.owner, first, "rollback", "production", http.StatusBadRequest)

	assert.Contains(t, answer.Message+strings.Join(detailTexts(answer), " "), `removing step_ref "b"`)
	assert.Equal(t, 90, a.timeoutOfReport(t), "the job that could go back did not either")
}

func detailTexts(answer APIError) []string {
	texts := make([]string, 0, len(answer.Details))
	for _, detail := range answer.Details {
		texts = append(texts, fmt.Sprint(detail))
	}
	return texts
}

func TestDeploymentBundleRefused_BUN076(t *testing.T) {
	a := newBundleAPI(t)
	good := fmt.Sprintf(oneJob, 60, "good")
	refuse := func(t *testing.T, rec *httptest.ResponseRecorder, status int) string {
		t.Helper()
		answer := answered[ErrorResponse](t, rec, status).Error
		require.NotNil(t, answer)
		assert.Empty(t, a.deploymentRows(t), "no draft is left")
		return answer.Message + strings.Join(detailTexts(*answer), "\n")
	}
	for name, tc := range map[string]struct {
		manifest, problem string
		status            int
	}{
		"a manifest that is no bundle":    {`{"jobs":2}`, "version", http.StatusBadRequest},
		"no manifest":                     {`null`, "version", http.StatusBadRequest},
		"an unknown version":              {`{"version":"9","resources":{}}`, "version", http.StatusBadRequest},
		"a setting that does not exist":   {`{"version":"2","resources":{"jobs":[{"slug":"a","name":"A","endpoint":"https://example.com"}]}}`, "endpoint", 0},
		"a key twice":                     {`{"version":"2","resources":{},"resources":{}}`, "resources", 0},
		"the clear value of a variable":   {`{"version":"2","resources":{"environments":[{"slug":"e","name":"E","variables":{"TOKEN":"clear-secret"}}]}}`, "TOKEN", 0},
		"a URL with a token":              {strings.Replace(good, "example.com/report", "example.com/report?key=clear-secret", 1), "endpoint_url", 0},
		"a URL with a password in it":     {strings.Replace(good, "https://example.com", "https://me:clear-secret@example.com", 1), "endpoint_url", 0},
		"a subscription URL with a token": {`{"version":"2","resources":{"webhook_subscriptions":[{"url":"https://example.com/h?t=clear-secret","events":["run.completed"]}]}}`, "webhook_subscriptions[0].url", 0},
	} {
		t.Run("BUN-076 "+name, func(t *testing.T) {
			said := refuse(t, a.createDeployment(a.owner, "production", formatBundle, tc.manifest), cmp.Or(tc.status, http.StatusUnprocessableEntity))
			assert.Contains(t, said, tc.problem)
			assert.NotContains(t, said, "clear-secret")
		})
	}
	t.Run("BUN-076 a canary of a bundle", func(t *testing.T) {
		said := refuse(t, a.createDeployment(a.owner, "production", formatBundle, good, `,"strategy":"canary","canary_percent":10`), http.StatusBadRequest)
		assert.Contains(t, said, "canary")
	})
	t.Run("BUN-076 an unknown format", func(t *testing.T) {
		rec := a.createDeployment(a.owner, "production", "yaml", good)
		assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, rec.Code, rec.Body.String())
		assert.Empty(t, a.deploymentRows(t))
	})
	t.Run("BUN-076 the database refuses a canary of a bundle too", func(t *testing.T) {
		id := a.finalized(t, "production", formatBundle, good)
		_, err := a.db.Pool.Exec(context.Background(), `UPDATE deployment_versions SET strategy = 'canary', canary_percent = 10 WHERE id::text = $1`, id)
		require.ErrorContains(t, err, "deployment_versions_bundle_direct_check")
	})
}

func TestPromoteBundlePermissions_BUN076(t *testing.T) {
	ctx := context.Background()
	a := newBundleAPI(t)
	manifest := `{"version":"2","resources":{"job_groups":[{"slug":"g","name":"G"}],"webhook_subscriptions":[{"url":"https://example.com/hook","events":["run.completed"]}]}}`
	id := a.finalized(t, "production", formatBundle, manifest)
	all := []string{
		domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionJobsRead, domain.PermissionJobsWrite,
		domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite,
	}
	for _, missing := range []string{domain.PermissionDeploymentsWrite, domain.PermissionJobsWrite, domain.PermissionJobsRead, domain.PermissionWebhooksWrite} {
		t.Run("BUN-076 without "+missing, func(t *testing.T) {
			var scopes []string
			for _, scope := range all {
				if scope != missing {
					scopes = append(scopes, scope)
				}
			}
			key := a.key(t, "", scopes...)
			for _, action := range []string{"promote", "rollback"} {
				assert.Contains(t, a.moveRefused(t, key, id, action, "production", http.StatusForbidden).Message, missing)
			}
		})
	}
	t.Run("BUN-076 a key of one environment", func(t *testing.T) {
		env := &domain.Environment{ProjectID: a.project, Name: "Bound", Slug: "bound"}
		require.NoError(t, a.admin.CreateEnvironment(ctx, a.projectScope(t), env))
		bound := a.key(t, env.ID, all...)
		before := a.deploymentRows(t)
		assert.Equal(t, http.StatusForbidden, a.createDeployment(bound, "bound", formatBundle, manifest).Code)
		assert.Equal(t, before, a.deploymentRows(t))
		assert.Equal(t, http.StatusCreated, a.createDeployment(bound, "bound", formatJSON, `{}`).Code)
	})
	t.Run("BUN-076 a deployment of another project", func(t *testing.T) {
		other := a.in(t, newAppProject(t, a.appRoleAPI, "deploy-bundle-other"))
		other.moveRefused(t, other.owner, id, "promote", "production", http.StatusNotFound)
	})
	t.Run("BUN-076 with every permission", func(t *testing.T) {
		moved := answered[PromotedDeployment](t, a.moveDeployment(a.key(t, "", all...), id, "promote", "production"), http.StatusOK)
		assert.Equal(t, 2, moved.Bundle.Created)
	})
}

func TestPromoteBundleLabels_BUN076(t *testing.T) {
	a := newBundleAPI(t)
	production := a.finalized(t, "production", formatBundle, fmt.Sprintf(oneJob, 60, "production"))
	staging := a.finalized(t, "staging", formatBundle, fmt.Sprintf(oneJob, 90, "staging"))
	a.promoted(t, production, "production")

	answer := a.moveRefused(t, a.owner, staging, "promote", "staging", http.StatusConflict)
	assert.Contains(t, answer.Message, `"production"`)

	t.Run("BUN-076 a deployment without a bundle frees the label", func(t *testing.T) {
		a.promoted(t, a.finalized(t, "production", formatJSON, `{}`), "production")
		assert.Equal(t, 60, a.timeoutOfReport(t), "what the bundle wrote stays")
		a.promoted(t, staging, "staging")
		assert.Equal(t, 90, a.timeoutOfReport(t))
		assert.Contains(t, a.moveRefused(t, a.owner, production, "rollback", "production", http.StatusConflict).Message, `"staging"`)
	})
}

// The active deployment is always the one whose bundle the project has, whichever of the promotes was last.
func TestPromoteBundlesThatMeet_BUN076(t *testing.T) {
	t.Run("BUN-076 one label", func(t *testing.T) {
		a := newBundleAPI(t)
		const n = 4
		ids := make([]string, n)
		for i := range ids {
			ids[i] = a.finalized(t, "production", formatBundle, fmt.Sprintf(oneJob, 60+i, "meet"))
		}
		answers := make([]*httptest.ResponseRecorder, n)
		group := tasks.New(t)
		for i, id := range ids {
			group.Go(func() { answers[i] = a.moveDeployment(a.owner, id, "promote", "production") })
		}
		group.Go(func() { a.send(t, a.owner, "check", fmt.Sprintf(oneJob, 200, "reader"), "", "") })
		group.Wait()
		for i := range answers {
			assert.Equal(t, http.StatusOK, answers[i].Code, answers[i].Body.String())
		}
		var manifest json.RawMessage
		require.NoError(t, a.db.Pool.QueryRow(context.Background(),
			`SELECT manifest FROM deployment_versions WHERE project_id::text = $1 AND promoted_at IS NOT NULL`, a.project).Scan(&manifest))
		assert.Contains(t, strings.ReplaceAll(string(manifest), " ", ""), fmt.Sprintf(`"timeout_secs":%d`, a.timeoutOfReport(t)))
		assert.Equal(t, n-1, a.count(t, `SELECT count(DISTINCT replaced_deployment_id) FROM deployment_versions WHERE project_id::text = $1`, a.project))
	})
	t.Run("BUN-076 two labels", func(t *testing.T) {
		a := newBundleAPI(t)
		labels := []string{"production", "staging"}
		ids := []string{
			a.finalized(t, labels[0], formatBundle, fmt.Sprintf(oneJob, 60, "one")),
			a.finalized(t, labels[1], formatBundle, fmt.Sprintf(oneJob, 90, "two")),
		}
		answers := make([]*httptest.ResponseRecorder, 2)
		group := tasks.New(t)
		for i := range ids {
			group.Go(func() { answers[i] = a.moveDeployment(a.owner, ids[i], "promote", labels[i]) })
		}
		group.Wait()
		won, timeout := 0, 60
		if answers[0].Code != http.StatusOK {
			won, timeout = 1, 90
		}
		assert.Equal(t, http.StatusOK, answers[won].Code, answers[won].Body.String())
		assert.Equal(t, http.StatusConflict, answers[1-won].Code, answers[1-won].Body.String())
		assert.Contains(t, answers[1-won].Body.String(), labels[won])
		assert.Equal(t, timeout, a.timeoutOfReport(t))
	})
}

func TestFinalizeDeploymentChecksum_BUN068(t *testing.T) {
	a := newBundleAPI(t)
	created := answered[DeploymentResponse](t, a.createDeployment(a.owner, "production", formatJSON, `{"jobs":2}`, `,"checksum":"mine"`), http.StatusCreated)
	assert.Regexp(t, `^sha256:[0-9a-f]{64}$`, created.ManifestChecksum)
	assert.Equal(t, "mine", created.Checksum)
	finalize := func(checksum string) *httptest.ResponseRecorder {
		return a.bearer(http.MethodPost, "/v2/deployments/"+created.ID+"/finalize", a.owner,
			fmt.Sprintf(`{"project_id":%q,"environment":"production","manifest_checksum":%q}`, a.project, checksum))
	}
	before := a.deploymentRows(t)
	answer := answered[ErrorResponse](t, finalize("sha256:other"), http.StatusConflict).Error
	require.NotNil(t, answer)
	assert.Contains(t, answer.Message, "manifest_checksum")
	assert.Equal(t, before, a.deploymentRows(t), "BUN-068: the draft stays a draft")

	finalized := answered[DeploymentResponse](t, finalize(created.ManifestChecksum), http.StatusOK)
	assert.Equal(t, domain.DeploymentVersionStatusFinalized, finalized.Status)
}
