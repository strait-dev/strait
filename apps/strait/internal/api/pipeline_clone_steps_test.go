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
func TestREST354_ClonePipelineKeepsEveryStepField(t *testing.T) {
	t.Parallel()

	var source domain.PipelineStep
	fillEveryField(t, reflect.ValueOf(&source).Elem())
	source.StepType = domain.PipelineStepTypeJob

	var created []domain.PipelineStep
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Original", Slug: "original"}, nil
		},
		ListStepsByPipelineFunc: func(context.Context, string) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{source}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
		},
		CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
			wf.ID = "wf-clone"
			return nil
		},
		CreatePipelineStepFunc: func(_ context.Context, step *domain.PipelineStep) error {
			created = append(created, *step)
			return nil
		},
		CreatePipelineVersionSnapshotFunc: func(context.Context, string, int) error { return nil },
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/clone", `{}`))

	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Len(t, created, 1)
	assert.Equal(t, "wf-clone", created[0].PipelineID)
	assert.Empty(t, created[0].ID, "the store names the new step")
	assert.Zero(t, created[0].CreatedAt)
	diff := cmp.Diff(source, created[0], cmpopts.IgnoreFields(domain.PipelineStep{}, "ID", "PipelineID", "CreatedAt"))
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
