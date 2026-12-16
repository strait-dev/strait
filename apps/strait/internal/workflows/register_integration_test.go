//go:build integration

package workflows

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// registerWorld is a database of its own with one project. Each test makes its own, so this
// package needs no TestMain.
type registerWorld struct {
	pool    *pgxpool.Pool
	queries *store.Queries
	service *Service
	project string
	scope   store.ProjectScope
}

func newRegisterWorld(t *testing.T) *registerWorld {
	t.Helper()
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "workflows")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	queries := store.New(db.Pool)
	queries.SetSecretEncryptionKey("workflow-test-encryption-key-of-32-bytes")
	service, err := New(Config{Store: queries, CheckURL: allowAll})
	require.NoError(t, err)
	w := &registerWorld{pool: db.Pool, queries: queries, service: service}
	w.project = w.newProject(t)
	w.scope, err = store.NewProjectScope(w.project)
	require.NoError(t, err)
	return w
}

func (w *registerWorld) newProject(t *testing.T) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	_, err := w.pool.Exec(context.Background(), `INSERT INTO projects (id, name) VALUES ($1, $2)`, id, "workflows "+id)
	require.NoError(t, err)
	return id
}

func (w *registerWorld) register(t *testing.T, req *RegisterRequest) *RegisterReply {
	t.Helper()
	reply, err := w.service.Register(context.Background(), w.scope, req)
	require.NoError(t, err)
	return reply
}

func (w *registerWorld) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, w.pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func registration(codeVersion string, defs ...domain.WorkflowDefinitionInput) *RegisterRequest {
	if len(defs) == 0 {
		defs = []domain.WorkflowDefinitionInput{{Slug: "order"}}
	}
	return &RegisterRequest{
		Protocol: domain.WorkflowProtocolVersion, CodeVersion: codeVersion, URL: "https://shop.example.com/api/strait",
		SigningSecret: "a-signing-secret-of-at-least-32-bytes", Workflows: defs,
	}
}

func TestConform_WFL009_ANewCodeVersionBecomesCurrentAndRunsStayPinned(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	ctx := context.Background()

	first := w.register(t, registration("v1"))
	require.Len(t, first.Workflows, 1)
	assert.Equal(t, "created", first.Workflows[0].Status)
	assert.True(t, first.Workflows[0].Current)
	run, fresh, err := w.service.Trigger(ctx, w.scope, &TriggerRequest{Slug: "order"})
	require.NoError(t, err)
	require.True(t, fresh)
	assert.Equal(t, "v1", run.CodeVersion)

	trace := wftrace.New(wftrace.Vars{}, w.versionState(t, run.ID)...)
	second := w.register(t, registration("v2"))
	require.NoError(t, trace.Record("Deploy", nil, w.versionState(t, run.ID)...))
	tracelog.Conform(t, trace.Log(), workflowVersionModel)
	assert.Equal(t, "created", second.Workflows[0].Status)
	assert.True(t, second.Workflows[0].Current)
	assert.Equal(t, first.Workflows[0].WorkflowID, second.Workflows[0].WorkflowID)
	assert.Equal(t, 2, w.count(t, `SELECT count(*) FROM workflow_versions WHERE workflow_id = $1`, first.Workflows[0].WorkflowID))

	pinned, err := w.queries.GetWorkflowRun(ctx, w.scope, run.ID)
	require.NoError(t, err)
	assert.Equal(t, "v1", pinned.CodeVersion, "a started run keeps its version")
	assert.Equal(t, run.VersionID, pinned.VersionID)
	next, _, err := w.service.Trigger(ctx, w.scope, &TriggerRequest{Slug: "order"})
	require.NoError(t, err)
	assert.Equal(t, "v2", next.CodeVersion, "a new run starts on the current version")
}

func TestWFL010_TheSameCodeVersionTwiceIsANoOp(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)

	first := w.register(t, registration("v1"))
	again := w.register(t, registration("v1"))
	assert.Equal(t, "unchanged", again.Workflows[0].Status)
	assert.True(t, again.Workflows[0].Current)
	assert.Equal(t, first.Workflows[0].WorkflowID, again.Workflows[0].WorkflowID)
	assert.Equal(t, 1, w.count(t, `SELECT count(*) FROM workflow_versions WHERE project_id = $1`, w.project))

	changed := registration("v1", domain.WorkflowDefinitionInput{Slug: "order", Description: "another definition"})
	_, err := w.service.Register(context.Background(), w.scope, changed)
	assert.Equal(t, CodeCodeVersionConflict, registerRefusal(t, err).Code)
	assert.Equal(t, 1, w.count(t, `SELECT count(*) FROM workflow_versions WHERE project_id = $1`, w.project))
}

func TestRegistrationNeverRollsBackWithoutActivate(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)

	w.register(t, registration("v1"))
	w.register(t, registration("v2"))
	old := w.register(t, registration("v1"))
	assert.False(t, old.Workflows[0].Current, "an old instance that starts again takes nothing back")
	rollback := registration("v1")
	rollback.Activate = true
	assert.True(t, w.register(t, rollback).Workflows[0].Current)
}

func TestRegistrationOfAllOrNone(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)

	w.register(t, registration("v1", domain.WorkflowDefinitionInput{Slug: "a"}))
	mixed := registration("v1", domain.WorkflowDefinitionInput{Slug: "b"}, domain.WorkflowDefinitionInput{Slug: "a", Name: "renamed"})
	_, err := w.service.Register(context.Background(), w.scope, mixed)
	assert.Equal(t, CodeCodeVersionConflict, registerRefusal(t, err).Code)
	assert.Equal(t, 0, w.count(t, `SELECT count(*) FROM workflow_versions v JOIN workflows f ON f.id = v.workflow_id
		WHERE f.project_id = $1 AND f.slug = 'b'`, w.project), "b is not registered when a is refused")
}

func TestRegistrationSecrets(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	ctx := context.Background()

	fresh := registration("v1")
	fresh.SigningSecret = ""
	made := w.register(t, fresh)
	assert.NotEmpty(t, made.SigningSecret, "a new endpoint without a secret gets one")
	assert.Empty(t, w.register(t, fresh).SigningSecret, "the secret is shown once")

	rotate := registration("v1")
	rotate.SigningSecret = "another-signing-secret-of-32-bytes-or-more"
	_, err := w.service.Register(ctx, w.scope, rotate)
	assert.Equal(t, CodeForbidden, registerRefusal(t, err).Code, "a rotation needs secrets:write")

	rotate.MayChangeTargets = true
	w.register(t, rotate)
	var endpointID string
	require.NoError(t, w.pool.QueryRow(ctx, `SELECT id::text FROM workflow_endpoints WHERE project_id = $1`, w.project).Scan(&endpointID))
	secrets, err := w.queries.OpenWorkflowEndpoint(ctx, w.scope, endpointID)
	require.NoError(t, err)
	assert.Equal(t, rotate.SigningSecret, string(secrets.Current.Reveal()))
	assert.Equal(t, made.SigningSecret, string(secrets.Previous.Reveal()), "both sign for a while after a rotation")
	var stored string
	require.NoError(t, w.pool.QueryRow(ctx, `SELECT signing_secret FROM workflow_endpoints WHERE id = $1`, endpointID).Scan(&stored))
	assert.NotContains(t, stored, rotate.SigningSecret, "the secret is stored encrypted")
}

func TestRegistrationOfAnotherAddressNeedsSecretsWrite(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)

	w.register(t, registration("v1"))
	moved := registration("v2")
	moved.URL = "https://elsewhere.example.com/strait"
	_, err := w.service.Register(context.Background(), w.scope, moved)
	assert.Equal(t, CodeForbidden, registerRefusal(t, err).Code)
	moved.MayChangeTargets = true
	assert.True(t, w.register(t, moved).Workflows[0].Current)
}

func TestRegistrationSetsTheVersionGonePolicy(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	ctx := context.Background()
	policy := func(t *testing.T) domain.VersionGonePolicy {
		t.Helper()
		got, err := w.service.Get(ctx, w.scope, "", "order")
		require.NoError(t, err)
		return got.VersionGone
	}

	t.Run("WFL-247 a new workflow moves on unless the registration says hold", func(t *testing.T) {
		first := w.register(t, registration("v1"))
		assert.Equal(t, domain.VersionGoneMoveOn, first.Workflows[0].VersionGone)
		assert.Equal(t, domain.VersionGoneMoveOn, policy(t))
	})

	t.Run("WFL-247 the policy changes under a known code version without a conflict or a new version", func(t *testing.T) {
		held := w.register(t, registration("v1", domain.WorkflowDefinitionInput{Slug: "order", VersionGone: domain.VersionGoneHold}))
		assert.Equal(t, "unchanged", held.Workflows[0].Status)
		assert.Equal(t, domain.VersionGoneHold, held.Workflows[0].VersionGone)
		assert.Equal(t, domain.VersionGoneHold, policy(t))
		assert.Equal(t, 1, w.count(t, `SELECT count(*) FROM workflow_versions WHERE project_id = $1`, w.project))
	})

	t.Run("WFL-247 a registration that names no policy keeps the one the workflow has", func(t *testing.T) {
		again := w.register(t, registration("v2"))
		assert.Equal(t, "created", again.Workflows[0].Status)
		assert.Equal(t, domain.VersionGoneHold, again.Workflows[0].VersionGone)
		assert.Equal(t, domain.VersionGoneHold, policy(t))
	})

	t.Run("WFL-247 a run reads the policy the last registration set", func(t *testing.T) {
		w.register(t, registration("v2", domain.WorkflowDefinitionInput{Slug: "order", VersionGone: domain.VersionGoneMoveOn}))
		run, _, err := w.service.Trigger(ctx, w.scope, &TriggerRequest{Slug: "order"})
		require.NoError(t, err)
		call, err := w.queries.GetWorkflowCallRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.VersionGoneMoveOn, call.VersionGone)
	})

	t.Run("WFL-249 the read names the workflow by id or slug and shows its current version", func(t *testing.T) {
		bySlug, err := w.service.Get(ctx, w.scope, "", "order")
		require.NoError(t, err)
		byID, err := w.service.Get(ctx, w.scope, bySlug.ID, "")
		require.NoError(t, err)
		assert.Equal(t, bySlug.ID, byID.ID)
		assert.Equal(t, "v2", byID.Current.CodeVersion)
		assert.Equal(t, domain.ExecutionModeHTTP, byID.Current.Target.Mode)
		assert.Equal(t, "https://shop.example.com/api/strait", byID.Current.Target.URL)
		assert.True(t, byID.Enabled)

		other, err := store.NewProjectScope(w.newProject(t))
		require.NoError(t, err)
		_, err = w.service.Get(ctx, other, bySlug.ID, "")
		assert.Equal(t, CodeNotFound, registerRefusal(t, err).Code, "a workflow of another project is not found")
		_, err = w.service.Get(ctx, w.scope, "", "missing")
		assert.Equal(t, CodeNotFound, registerRefusal(t, err).Code)
	})
}
