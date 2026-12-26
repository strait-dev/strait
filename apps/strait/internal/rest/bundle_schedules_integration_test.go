//go:build integration

package rest

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bundle"
	"strait/internal/domain"
	"strait/internal/usage"
)

const scheduledJob = `{"version":"2","resources":{
	"jobs":[{"slug":"report","name":"Report","endpoint_url":"https://example.com/report"}],
	"schedules":[{"target_kind":"job","target_slug":"report","name":"nightly","cron":%q}]}}`

func TestApplyBundleSchedules_BUN007(t *testing.T) {
	ctx := context.Background()
	a := newBundleAPI(t)
	created := a.apply(t, fmt.Sprintf(scheduledJob, "0 6 * * *"))
	assert.Equal(t, map[string]bundle.DiffAction{"job report": bundle.DiffCreate, "schedule job/report/nightly": bundle.DiffCreate}, actions(created))
	before := a.config(t).Schedules
	require.Len(t, before, 1)
	assert.NotEmpty(t, before[0].CreatedBy)
	scope := a.projectScope(t)
	_, err := a.admin.PauseSchedule(ctx, scope, before[0].ID, "holiday")
	require.NoError(t, err)

	changed := a.apply(t, fmt.Sprintf(scheduledJob, "0 7 * * *"))

	assert.Equal(t, bundle.DiffUpdate, actions(changed)["schedule job/report/nightly"])
	after := a.config(t).Schedules
	require.Len(t, after, 1)
	assert.Equal(t, before[0].ID, after[0].ID, "the name says which schedule it is")
	assert.Equal(t, "0 7 * * *", after[0].Cron)
	assert.Equal(t, "holiday", after[0].PauseReason, "an import does not resume a paused schedule")
	for _, action := range []string{domain.AuditActionScheduleCreated, domain.AuditActionScheduleUpdated} {
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM record_entries WHERE project_id::text = $1 AND action = $2 AND subject_id = $3`,
			a.project, action, after[0].ID), action)
	}

	t.Run("BUN-007 a schedule of what the project has and the bundle does not write", func(t *testing.T) {
		a.apply(t, `{"version":"2","resources":{"schedules":[{"target_kind":"job","target_slug":"report","name":"noon","cron":"0 12 * * *"}]}}`)
		assert.Len(t, a.config(t).Schedules, 2, "what the bundle does not name stays")
	})
	t.Run("BUN-007 a schedule of nothing", func(t *testing.T) {
		document := `{"version":"2","resources":{"schedules":[{"target_kind":"pipeline","target_slug":"report","name":"x","cron":"0 12 * * *"}]}}`
		a.refused(t, a.owner, document, "none", http.StatusUnprocessableEntity)
	})
}

// A schedule starts runs with nobody asked, so its writer has to be able to start them.
func TestApplyBundleSchedulePermissions_BUN059(t *testing.T) {
	a := newBundleAPI(t)
	document := fmt.Sprintf(scheduledJob, "0 6 * * *")
	checksum := a.check(t, document).Checksum
	all := []string{
		domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionJobsRead, domain.PermissionJobsWrite,
		domain.PermissionSchedulesRead, domain.PermissionSchedulesWrite, domain.PermissionJobsTrigger,
	}
	without := func(missing string) []string {
		var scopes []string
		for _, scope := range all {
			if scope != missing {
				scopes = append(scopes, scope)
			}
		}
		return scopes
	}
	for _, missing := range []string{domain.PermissionSchedulesRead, domain.PermissionSchedulesWrite, domain.PermissionJobsTrigger} {
		t.Run("BUN-059 without "+missing, func(t *testing.T) {
			answer := a.refused(t, a.key(t, "", without(missing)...), document, checksum, http.StatusForbidden)
			assert.Contains(t, answer.Message, missing)
		})
	}
	answered[BundleResult](t, a.send(t, a.key(t, "", all...), "apply", document, checksum, ""), http.StatusOK)

	t.Run("BUN-059 a schedule that does not change needs no trigger", func(t *testing.T) {
		checked := a.check(t, document)
		require.Equal(t, 2, checked.Skipped)
		answered[BundleResult](t, a.send(t, a.key(t, "", without(domain.PermissionJobsTrigger)...), "apply", document, checked.Checksum, ""), http.StatusOK)
	})
}

func TestApplyBundleScheduleLimit_BUN061(t *testing.T) {
	a := newBundleAPI(t)
	limits, err := usage.ParseLimits(`{"default":{"cron_schedules":1}}`)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: a.db.Pool, Limits: limits})
	require.NoError(t, err)
	a.srv.resourceLimit = svc
	a.apply(t, fmt.Sprintf(scheduledJob, "0 6 * * *"))
	second := `{"version":"2","resources":{"schedules":[{"target_kind":"job","target_slug":"report","name":"noon","cron":"0 12 * * *"}]}}`
	a.refused(t, a.owner, second, a.check(t, second).Checksum, http.StatusTooManyRequests)
	a.apply(t, fmt.Sprintf(scheduledJob, "0 8 * * *"))
}
