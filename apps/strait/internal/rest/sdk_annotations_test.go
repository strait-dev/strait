package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// An annotation is an event of the run. It joins the metadata of the run too, by which runs are filtered.
func TestSDK090_AnAnnotationIsAnEventOfTheRun(t *testing.T) {
	t.Parallel()

	type written struct {
		store    *eventBatchStore
		metadata map[string]string
	}
	post := func(t *testing.T, body string, failure error) (*httptest.ResponseRecorder, *written) {
		t.Helper()
		out := &written{metadata: map[string]string{}}
		out.store = &eventBatchStore{kept: 10, APIStoreMock: &APIStoreMock{
			UpdateRunMetadataFunc: func(_ context.Context, id string, annotations map[string]string) error {
				assert.Equal(t, "run-1", id)
				assert.Empty(t, out.store.batches, "the metadata goes before the events")
				maps.Copy(out.metadata, annotations)
				return failure
			},
		}}
		srv := newTestServer(t, out.store, &mockQueue{}, &mockPublisher{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/events", "run-1", body))
		return rec, out
	}
	annotated := func(t *testing.T, annotations map[string]string) string {
		t.Helper()
		text, err := json.Marshal(map[string]any{"events": []any{map[string]any{"message": "first"}, map[string]any{"annotations": annotations}}})
		require.NoError(t, err)
		return string(text)
	}
	many := func(n int) map[string]string {
		out := make(map[string]string, n)
		for i := range n {
			out[fmt.Sprint("key-", i)] = "v"
		}
		return out
	}

	t.Run("a batch may hold log lines and annotations, and the last value of a key wins", func(t *testing.T) {
		t.Parallel()
		rec, out := post(t, `{"events":[{"annotations":{"env":"stage","region":"eu"}},{"message":"hello"},{"type":"annotation","message":"moved","annotations":{"env":"prod"}}]}`, nil)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Equal(t, map[string]string{"env": "prod", "region": "eu"}, out.metadata)
		require.Len(t, out.store.batches, 1)
		events := out.store.batches[0]
		require.Len(t, events, 3)
		assert.Equal(t, domain.EventAnnotation, events[0].Type)
		assert.JSONEq(t, `{"env":"stage","region":"eu"}`, string(events[0].Data))
		assert.Equal(t, domain.EventLog, events[1].Type)
		assert.Equal(t, "moved", events[2].Message)
	})

	t.Run("a run that is gone is not found, and nothing joins its timeline", func(t *testing.T) {
		t.Parallel()
		rec, out := post(t, `{"events":[{"annotations":{"env":"prod"}}]}`, store.ErrRunNotFound)
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.Empty(t, out.store.batches)
	})

	t.Run("the limits themselves are accepted", func(t *testing.T) {
		t.Parallel()
		annotations := many(49)
		annotations[strings.Repeat("k", 128)] = strings.Repeat("v", 1024)
		rec, out := post(t, annotated(t, annotations), nil)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Equal(t, annotations, out.metadata)
	})

	perEvent := func(annotations map[string]string) string { return annotated(t, annotations) }
	for name, refused := range map[string]struct{ body, want string }{
		"51 annotations":             {perEvent(many(51)), "events[1]: too many annotations (max 50)"},
		"a key of 129 characters":    {perEvent(map[string]string{strings.Repeat("k", 129): "v"}), "events[1]: annotation key too long (max 128 characters)"},
		"an empty key":               {perEvent(map[string]string{" ": "v"}), "events[1]: annotation keys must be non-empty"},
		"a value of 1025 characters": {perEvent(map[string]string{"k": strings.Repeat("v", 1025)}), "events[1]: annotation value too long (max 1024 characters)"},
		"annotations of a log line":  {`{"events":[{"type":"log","annotations":{"a":"b"}}]}`, "events[0]: annotations belong to an event of the type annotation"},
		"data beside annotations":    {`{"events":[{"data":{"a":1},"annotations":{"a":"b"}}]}`, "events[0]: an event has data or annotations, not both"},
		"an annotation of nothing":   {`{"events":[{"type":"annotation","message":"x"}]}`, "events[0]: an annotation needs annotations"},
		"51 annotations in two events": {func() string {
			one, two := many(50), map[string]string{"other": "v"}
			text, err := json.Marshal(map[string]any{"events": []any{map[string]any{"annotations": one}, map[string]any{"annotations": two}}})
			require.NoError(t, err)
			return string(text)
		}(), "too many annotations (max 50)"},
	} {
		t.Run(name+" is refused and nothing is written", func(t *testing.T) {
			t.Parallel()
			rec, out := post(t, refused.body, nil)
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), refused.want)
			assert.Empty(t, out.metadata)
			assert.Empty(t, out.store.batches)
		})
	}
}
