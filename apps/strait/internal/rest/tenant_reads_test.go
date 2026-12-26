package rest

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// tenantReadStore records the scope of each scoped read by id.
type tenantReadStore struct {
	*APIStoreMock

	scopes []store.TenantScope
}

func (s *tenantReadStore) GetRunScoped(_ context.Context, scope store.TenantScope, _ string) (*domain.JobRun, error) {
	s.scopes = append(s.scopes, scope)
	return nil, store.ErrRunNotFound
}

func (s *tenantReadStore) GetJobScoped(_ context.Context, scope store.TenantScope, _ string) (*domain.Job, error) {
	s.scopes = append(s.scopes, scope)
	return nil, store.ErrJobNotFound
}

func (s *tenantReadStore) GetPipelineScoped(_ context.Context, scope store.ProjectScope, _ string) (*domain.Pipeline, error) {
	s.scopes = append(s.scopes, scope)
	return nil, store.ErrPipelineNotFound
}

func (s *tenantReadStore) GetPipelineRunScoped(_ context.Context, scope store.ProjectScope, _ string) (*domain.PipelineRun, error) {
	s.scopes = append(s.scopes, scope)
	return nil, store.ErrPipelineRunNotFound
}

func (s *tenantReadStore) GetWebhookSubscriptionScoped(_ context.Context, scope store.ProjectScope, _ string) (*domain.WebhookSubscription, error) {
	s.scopes = append(s.scopes, scope)
	return nil, store.ErrWebhookSubscriptionNotFound
}

func readEachByID(ctx context.Context, srv *Server) {
	_, _ = srv.tenantRun(ctx, "run-1")
	_, _ = srv.tenantJob(ctx, "job-1")
	_, _ = srv.projectJob(ctx, "job-1")
	_, _ = srv.tenantPipeline(ctx, "pipeline-1")
	_, _ = srv.tenantPipelineRun(ctx, "pipeline-run-1")
	_, _ = tenantWebhookSubscription(ctx, srv.webhookSubscriptionStore(), "subscription-1")
}

func TestReadsByIDCarryTheCallersScope(t *testing.T) {
	t.Parallel()

	project, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	environment, err := store.NewScope("proj-1", "env-1")
	require.NoError(t, err)
	projectCtx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	tests := []struct {
		name  string
		ctx   context.Context //nolint:containedctx // Each case carries the caller it runs as.
		want  []store.TenantScope
		by    int
		jobBy int
	}{
		{
			name: "DB-002 a project caller reads inside its project",
			ctx:  projectCtx,
			want: []store.TenantScope{project, project, project, project, project, project},
		},
		{
			name: "DB-003 an environment key reads runs and jobs inside its environment",
			ctx:  context.WithValue(projectCtx, ctxEnvironmentIDKey, "env-1"),
			want: []store.TenantScope{environment, environment, project, project, project, project},
		},
		{
			name:  "an internal caller that named no project reads by id",
			ctx:   context.Background(),
			by:    1,
			jobBy: 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := &tenantReadStore{APIStoreMock: &APIStoreMock{}}
			readEachByID(tc.ctx, newTestServer(t, ms, &mockQueue{}, nil))

			assert.Equal(t, tc.want, ms.scopes)
			assert.Len(t, ms.GetRunCalls(), tc.by)
			assert.Len(t, ms.GetJobCalls(), tc.jobBy)
			assert.Len(t, ms.GetPipelineCalls(), tc.by)
			assert.Len(t, ms.GetPipelineRunCalls(), tc.by)
			assert.Len(t, ms.GetWebhookSubscriptionCalls(), tc.by)
		})
	}
}

// A handler reads these rows by id through tenant_reads.go,
// which scopes the read to the caller. The status read model loads by id into a
// cache that its callers check against the caller.
func TestDB002_HandlersDoNotReadByIDAroundTheScope(t *testing.T) {
	t.Parallel()

	// A read goes through the composed store or an area accessor of it.
	unscoped := regexp.MustCompile(`(\.store|Store\(\))\.(GetRun|GetJob|GetPipeline|GetPipelineRun|GetWebhookSubscription)\(`)
	allowed, err := os.ReadFile("tenant_reads.go")
	require.NoError(t, err)
	require.NotEmpty(t, unscoped.FindAllString(string(allowed), -1), "the pattern no longer matches how the store is called")
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") || file == "tenant_reads.go" || file == "status_readmodel.go" {
			continue
		}
		source, err := os.ReadFile(file)
		require.NoError(t, err)
		assert.Empty(t, unscoped.FindAllString(string(source), -1), "%s reads by id around the caller's scope", file)
	}
}

// testProjectScope is the scope of one project for a test that calls a store-scoped helper directly.
func testProjectScope(t *testing.T, projectID string) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	return scope
}
