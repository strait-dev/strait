package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A cloned step is the source step under a new identity. The source here has
// every field set, so a field added to a step is covered without a change here.
func TestREST354_CloneWorkflowKeepsEveryStepField(t *testing.T) {
	t.Parallel()

	var source domain.WorkflowStep
	fillEveryField(t, reflect.ValueOf(&source).Elem())
	source.StepType = domain.WorkflowStepTypeJob

	var created []domain.WorkflowStep
	ms := &APIStoreMock{
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-1", Name: "Original", Slug: "original"}, nil
		},
		ListStepsByWorkflowFunc: func(context.Context, string) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{source}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
		},
		CreateWorkflowFunc: func(_ context.Context, wf *domain.Workflow) error {
			wf.ID = "wf-clone"
			return nil
		},
		CreateWorkflowStepFunc: func(_ context.Context, step *domain.WorkflowStep) error {
			created = append(created, *step)
			return nil
		},
		CreateWorkflowVersionSnapshotFunc: func(context.Context, string, int) error { return nil },
	}
	srv := newWorkflowTestServer(t, ms, &mockQueue{}, nil, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/workflows/wf-1/clone", `{}`))

	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Len(t, created, 1)
	assert.Equal(t, "wf-clone", created[0].WorkflowID)
	assert.Empty(t, created[0].ID, "the store names the new step")
	assert.Zero(t, created[0].CreatedAt)
	diff := cmp.Diff(source, created[0], cmpopts.IgnoreFields(domain.WorkflowStep{}, "ID", "WorkflowID", "CreatedAt"))
	assert.Empty(t, diff, "source (-) and clone (+)")
}

// fillEveryField sets each field of a struct to a value other than its zero.
func fillEveryField(t *testing.T, v reflect.Value) {
	t.Helper()
	for i := range v.NumField() {
		field, name := v.Field(i), v.Type().Field(i).Name
		switch {
		case field.Type() == reflect.TypeFor[time.Time]():
			field.Set(reflect.ValueOf(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)))
		case field.Kind() == reflect.String:
			field.SetString("x-" + name)
		case field.CanInt():
			field.SetInt(7)
		case field.Kind() == reflect.Slice && field.Type().Elem().Kind() == reflect.Uint8:
			field.SetBytes([]byte(`{"on_complete":true}`))
		case field.Kind() == reflect.Slice && field.Type().Elem().Kind() == reflect.String:
			field.Set(reflect.ValueOf([]string{"x-" + name}))
		default:
			require.Fail(t, "no value for field", "%s of kind %s", name, field.Kind())
		}
	}
}
