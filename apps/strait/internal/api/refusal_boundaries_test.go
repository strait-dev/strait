package api

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/pipelines"
	"strait/internal/store"
)

const databaseText = `ERROR: relation "pipeline_step_runs" does not exist (SQLSTATE 42P01)`

func TestStepActionsTellARefusalFromAFailure(t *testing.T) {
	t.Parallel()

	for _, action := range []string{"approve", "skip", "force-complete"} {
		for _, tt := range []struct {
			name   string
			err    error
			status int
		}{
			{"DUR-342 a refused " + action + " says why", &pipelines.StepRefusedError{Reason: "step review is already in terminal state"}, http.StatusBadRequest},
			{"DUR-342 a failed " + action + " shows no database text", errors.New(databaseText), http.StatusInternalServerError},
		} {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				callback := &mockPipelineTrigger{
					approveStepFn:       func(context.Context, string, string, string) error { return tt.err },
					skipStepFn:          func(context.Context, string, string, string) error { return tt.err },
					forceCompleteStepFn: func(context.Context, string, string, json.RawMessage) error { return tt.err },
				}
				ms := &APIStoreMock{
					GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
						return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
					},
				}
				srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, callback, nil)
				req := authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/"+action, `{}`)
				req.Header.Set("X-Actor-Id", "user:alice")
				rec := httptest.NewRecorder()

				srv.ServeHTTP(rec, req)

				require.Equal(t, tt.status, rec.Code, rec.Body.String())
				assert.NotContains(t, rec.Body.String(), "SQLSTATE")
				if tt.status == http.StatusBadRequest {
					assert.Contains(t, rec.Body.String(), "already in terminal state")
				}
			})
		}
	}
}

func TestOrganizationCheckTellsAMismatchFromAFailure(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.WithValue(context.Background(), ctxScopesKey, []string{"stats:read"}), ctxProjectIDKey, "proj-1")
	server := func(project *domain.Project, err error) *Server {
		return &Server{store: &APIStoreMock{
			GetProjectFunc: func(context.Context, store.ProjectScope) (*domain.Project, error) { return project, err },
		}}
	}

	t.Run("REST-287 a database failure is no refusal", func(t *testing.T) {
		t.Parallel()
		_, err := server(nil, errors.New(databaseText)).resolveUsageOrgIDTyped(ctx, "org-1")
		answer := answerOf(err)
		assert.Equal(t, http.StatusInternalServerError, answer.status)
		assert.NotContains(t, answer.body.Message, "SQLSTATE")
	})

	for name, project := range map[string]*domain.Project{
		"REST-287 another organization": {OrgID: "org-2"},
		"REST-287 no project":           nil,
	} {
		t.Run(name+" is forbidden", func(t *testing.T) {
			t.Parallel()
			err := store.ErrProjectNotFound
			if project != nil {
				err = nil
			}
			_, got := server(project, err).resolveUsageOrgIDTyped(ctx, "org-1")
			assert.Equal(t, http.StatusForbidden, answerOf(got).status)
		})
	}
}

func TestPipelineStepReferencesTellAMissingJobFromAFailure(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{{StepRef: "work", JobID: "job-1"}}
	subPipeline := []pipelineStepRequest{{StepRef: "again", SubPipelineID: "wf-2"}}
	server := func(err error) *Server {
		return &Server{store: &APIStoreMock{
			GetJobFunc:      func(context.Context, string) (*domain.Job, error) { return nil, err },
			GetPipelineFunc: func(context.Context, string) (*domain.Pipeline, error) { return nil, err },
		}}
	}
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	for _, tt := range []struct {
		name   string
		steps  []pipelineStepRequest
		err    error
		status int
	}{
		{"REST-288 a missing job", steps, store.ErrJobNotFound, http.StatusBadRequest},
		{"REST-288 a job lookup that failed", steps, errors.New(databaseText), http.StatusInternalServerError},
		{"REST-288 a missing sub-pipeline", subPipeline, store.ErrPipelineNotFound, http.StatusBadRequest},
		{"REST-288 a sub-pipeline lookup that failed", subPipeline, errors.New(databaseText), http.StatusInternalServerError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := server(tt.err).validatePipelineStepProjectReferences(ctx, "proj-1", tt.steps)
			require.Error(t, err)
			assert.Equal(t, tt.status, answerOf(err).status)
		})
	}
}

func TestBatchInsertOrder(t *testing.T) {
	t.Parallel()

	job := func(project, slug string) *domain.Job { return &domain.Job{ProjectID: project, Slug: slug} }
	jobs := []*domain.Job{job("p2", "a"), job("p1", "c"), nil, job("p1", "b"), job("p1", "b")}

	t.Run("REST-274 inserts go by project and slug, a repeated slug in request order", func(t *testing.T) {
		t.Parallel()
		got := batchInsertOrder(jobs, []*itemFailure{nil, nil, {}, nil, nil})
		assert.Equal(t, []int{3, 4, 1, 0}, got)
	})
}

// Not parallel: it replaces the resolver of the whole package.
//
//nolint:paralleltest // Replaces the process name resolver, so nothing may run beside it.
func TestEndpointValidationEndsWithTheRequest(t *testing.T) {
	// A name server that has not answered. With one that answers at once, the
	// answer and the end of the request race each other.
	t.Cleanup(httputil.SetLookupHostForTest(nil))
	resolver := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = resolver })
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	t.Run("REST-292 a request that is gone does not wait for the name lookup", func(t *testing.T) {
		start := time.Now()
		require.Error(t, strictURLServer().validateEndpointURL(ctx, "https://example.com/hook"))
		// The guard gives up on a silent name server after ten seconds, so an
		// answer well before that came from the end of the request.
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	// Every other address a request registers is judged on the same context, and
	// a lookup the request abandons refuses the address rather than admitting it.
	t.Run("REST-395 no other registration outlives its request either", func(t *testing.T) {
		const address = "https://example.com/hook"
		srv := strictURLServer()
		require.ErrorContains(t, srv.validateURL(ctx, address), "DNS lookup failed")
		require.ErrorContains(t, srv.validateURLWithTLS(ctx, address, true), "DNS lookup failed")
		require.ErrorContains(t, srv.validateLogDrainURL(ctx, address), "DNS lookup failed")
		require.ErrorContains(t, srv.validateNotificationChannel(ctx, domain.ChannelTypeWebhook,
			json.RawMessage(`{"url":"`+address+`"}`)), "DNS lookup failed")
		require.ErrorContains(t, srv.validatePipelineSteps(ctx, []pipelineStepRequest{{
			StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "order:1",
			EventNotifyURL: address,
		}}), "DNS lookup failed")
	})
}
