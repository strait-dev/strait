package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A send to one key and a send by prefix receive a wait the same way: the same
// transaction for what the wait holds, and the same resume after it.
func TestEVT296_ASendByKeyAndByPrefixReceiveAWaitAlike(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		trigger domain.EventTrigger
		want    []string
	}{
		"a job run's wait": {
			trigger: domain.EventTrigger{SourceType: domain.EventSourceJobRun, JobRunID: "run-1"},
			want:    []string{"requeue run-1", "enqueue run-1"},
		},
		"a workflow step's wait": {
			trigger: domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1"},
			want:    []string{"complete sr-1", "resume sr-1"},
		},
	} {
		for send, path := range map[string]string{
			"by key":    "/v1/events/order:1/send",
			"by prefix": "/v1/events/prefix/order:/send",
		} {
			t.Run(name+" "+send, func(t *testing.T) {
				t.Parallel()
				waiting := tt.trigger
				waiting.ID, waiting.EventKey, waiting.ProjectID = "evt-1", "order:1", "proj-1"
				waiting.Status, waiting.RequestedAt = domain.EventTriggerStatusWaiting, time.Now()

				var done []string
				ms := &APIStoreMock{
					GetEventTriggerByEventKeyForProjectFunc: func(context.Context, string, string) (*domain.EventTrigger, error) {
						found := waiting
						return &found, nil
					},
					ListEventTriggersByKeyPrefixFunc: func(context.Context, string, string) ([]domain.EventTrigger, error) {
						return []domain.EventTrigger{waiting}, nil
					},
					ReceiveEventAndRequeueRunFunc: func(_ context.Context, _ store.TenantScope, _ string, _ json.RawMessage, _ time.Time, runID string) error {
						done = append(done, "requeue "+runID)
						return nil
					},
					ReceiveEventAndCompleteStepFunc: func(_ context.Context, _ store.TenantScope, _ string, _ json.RawMessage, _ time.Time, stepRunID string) error {
						done = append(done, "complete "+stepRunID)
						return nil
					},
					GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
						return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateQueued}, nil
					},
				}
				srv := newEventTriggersTestServer(t, ms, &mockWorkflowTrigger{
					onEventReceivedFn: func(_ context.Context, trigger *domain.EventTrigger) error {
						done = append(done, "resume "+trigger.WorkflowStepRunID)
						return nil
					},
				})
				srv.queue = &mockQueue{enqueueExistingFn: func(_ context.Context, run *domain.JobRun) error {
					done = append(done, "enqueue "+run.ID)
					return nil
				}}

				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, path, `{"payload":{"ok":true}}`, "proj-1"))

				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, tt.want, done)
			})
		}
	}
}
