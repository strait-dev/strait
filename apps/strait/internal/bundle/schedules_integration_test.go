//go:build integration

package bundle_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"log"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bundle"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	if testDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "bundle"); err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	testDB.Cleanup(ctx)
	os.Exit(code)
}

var _ bundle.ScheduleStore[store.TenantScope] = (*store.Queries)(nil)

func newID() string { return uuid.Must(uuid.NewV7()).String() }

// targetProject is a project with a job, a pipeline and a workflow of the same slugs as every other one.
type targetProject struct {
	q     *store.Queries
	scope store.ProjectScope
	rows  bundle.ExportInput
	ids   map[string]string
}

func newTargetProject(t *testing.T) *targetProject {
	t.Helper()
	ctx := t.Context()
	q := store.New(testDB.Pool)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	projectID := newID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + projectID, Name: "p-" + projectID}))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	job := &domain.Job{ID: newID(), ProjectID: projectID, Name: "Report", Slug: "report", EndpointURL: "https://example.com/report", MaxAttempts: 3, TimeoutSecs: 60, Enabled: true}
	require.NoError(t, q.CreateJob(ctx, job))
	pipeline := &domain.Pipeline{ID: newID(), ProjectID: projectID, Name: "Nightly", Slug: "nightly", Enabled: true, Version: 1}
	require.NoError(t, q.CreatePipeline(ctx, pipeline))
	registered, err := q.RegisterWorkflows(ctx, scope, &store.WorkflowRegistration{
		CodeVersion: "v1", Protocol: domain.WorkflowProtocolVersion, URL: "https://example.com/workflows",
		SigningSecret: crypto.NewSecretString("an-example-signing-secret-of-32-bytes-or-more"),
		Workflows: []store.RegisteredDefinition{{
			Slug: "onboarding", Hash: sha256.Sum256([]byte(projectID)), Definition: domain.WorkflowDefinition{Name: "onboarding", MaxAttempts: 3},
		}},
	})
	require.NoError(t, err)
	workflowID := registered.Workflows[0].WorkflowID
	return &targetProject{
		q: q, scope: scope,
		ids: map[string]string{"report": job.ID, "nightly": pipeline.ID, "onboarding": workflowID},
		rows: bundle.ExportInput{
			ProjectID: projectID, Jobs: []domain.Job{*job}, Pipelines: []domain.Pipeline{*pipeline},
			Workflows:   []domain.Workflow{{ID: workflowID, Slug: "onboarding", Current: domain.WorkflowVersion{CodeVersion: "v1"}}},
			JobIDToSlug: map[string]string{job.ID: "report"},
		},
	}
}

func (p *targetProject) schedules(t *testing.T) []domain.Schedule {
	t.Helper()
	found, err := p.q.ListSchedules(t.Context(), p.scope, store.ScheduleFilter{}, 100, nil)
	require.NoError(t, err)
	return found
}

func (p *targetProject) read(t *testing.T) bundle.ExportInput {
	t.Helper()
	in := p.rows
	in.Schedules = p.schedules(t)
	return in
}

// apply does what the route does for the schedules of a bundle: the configuration lock, the diff and the writes in one
// transaction. It returns the action on each schedule.
func (p *targetProject) apply(t *testing.T, b *bundle.Bundle) map[string]bundle.DiffAction {
	t.Helper()
	actions := map[string]bundle.DiffAction{}
	require.NoError(t, p.q.RunInTx(t.Context(), func(ctx context.Context, tx *store.Queries) error {
		if err := tx.LockProjectConfig(ctx, p.scope); err != nil {
			return err
		}
		in := p.read(t)
		current, err := bundle.Snapshot(in)
		if err != nil {
			return err
		}
		diff, err := bundle.Diff(b, current)
		if err != nil {
			return err
		}
		for i := range diff {
			spec, ok := bundle.Desired[bundle.ScheduleSpec](&diff[i])
			if !ok {
				continue
			}
			actions[diff[i].Slug] = diff[i].Action
			if diff[i].Action == bundle.DiffSkip {
				continue
			}
			_, err := bundle.ApplySchedule[store.TenantScope](ctx, tx, p.scope, &diff[i], bundle.ScheduleInto{
				ProjectID: p.scope.ProjectID(), TargetID: p.ids[spec.TargetSlug], Actor: "user-1", Current: in.Schedules,
			})
			if err != nil {
				return err
			}
		}
		return nil
	}))
	return actions
}

// The schedules of one project arrive in another, a second apply changes nothing, and a change of one field keeps the rest.
func TestApplySchedule_BUN049_SchedulesOfEachTargetTravel(t *testing.T) {
	from, to := newTargetProject(t), newTargetProject(t)
	for slug, kind := range map[string]domain.ScheduleTargetKind{
		"report": domain.ScheduleTargetJob, "nightly": domain.ScheduleTargetPipeline, "onboarding": domain.ScheduleTargetWorkflow,
	} {
		require.NoError(t, from.q.CreateSchedule(t.Context(), from.scope, &domain.Schedule{
			TargetKind: kind, TargetID: from.ids[slug], Name: "mornings", Cron: "0 9 * * *", Timezone: "Europe/Lisbon",
			OverlapPolicy: domain.OverlapPolicySkip, Payload: json.RawMessage(`{"full": true}`),
		}))
	}
	exported, err := bundle.Export(from.read(t))
	require.NoError(t, err)
	document, err := bundle.MarshalYAML(exported)
	require.NoError(t, err)
	desired, err := bundle.UnmarshalYAML(document)
	require.NoError(t, err)
	desired.FillDefaults(bundle.Defaults{})
	names := []string{"job/report/mornings", "pipeline/nightly/mornings", "workflow/onboarding/mornings"}
	all := func(action bundle.DiffAction) map[string]bundle.DiffAction {
		return map[string]bundle.DiffAction{names[0]: action, names[1]: action, names[2]: action}
	}

	assert.Equal(t, all(bundle.DiffCreate), to.apply(t, desired))
	made := to.schedules(t)
	require.Len(t, made, 3)
	for _, s := range made {
		assert.Equal(t, "user-1", s.CreatedBy)
		assert.Equal(t, "Europe/Lisbon", s.Timezone)
		assert.JSONEq(t, `{"full":true}`, string(s.Payload))
	}
	assert.Equal(t, all(bundle.DiffSkip), to.apply(t, desired), "BUN-051 the same bundle twice")

	// The leader moves a schedule to its next time. A change of something else than the times has to leave it there.
	_, err = testDB.Pool.Exec(t.Context(), `UPDATE schedules SET next_fire_at = now() + interval '5 hours' WHERE project_id = $1`, to.scope.ProjectID())
	require.NoError(t, err)
	before := to.schedules(t)
	for i := range desired.Resources.Schedules {
		desired.Resources.Schedules[i].Payload = nil
	}
	assert.Equal(t, all(bundle.DiffUpdate), to.apply(t, desired))
	after := to.schedules(t)
	require.Len(t, after, 3)
	for i := range after {
		assert.Empty(t, after[i].Payload)
		assert.Equal(t, before[i].ID, after[i].ID)
		assert.Equal(t, before[i].NextFireAt, after[i].NextFireAt, "no time is lost or fired again")
	}

	desired.Resources.Schedules = nil
	assert.Empty(t, to.apply(t, desired))
	assert.Len(t, to.schedules(t), 3, "BUN-046 a schedule the bundle does not name is left alone")
}
