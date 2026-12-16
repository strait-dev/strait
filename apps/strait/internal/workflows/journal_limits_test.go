package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/groupcommit"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// answeringSaveStore answers every save of a statement as saved, with no database.
type answeringSaveStore struct{ SaveStore }

func (answeringSaveStore) SaveWorkflowSteps(_ context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	answers := make([]store.WorkflowSaveAnswer, len(saves))
	for i := range saves {
		answers[i] = store.WorkflowSaveAnswer{Verdict: store.WorkflowSaved, Steps: make([]store.WorkflowSavedStep, len(saves[i].Steps))}
	}
	return answers, nil
}

// heldSaveStore holds its first statement until release, and answers every save as saved.
type heldSaveStore struct {
	answeringSaveStore

	started, release chan struct{}
}

func (h *heldSaveStore) SaveWorkflowSteps(ctx context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	select {
	case <-h.started:
	default:
		close(h.started)
		<-h.release
	}
	return h.answeringSaveStore.SaveWorkflowSteps(ctx, saves)
}

func completedSave(name string) *SaveRequest {
	return &SaveRequest{Steps: []StepWrite{{Name: name, Type: "run", State: StepCompleted, Result: json.RawMessage(`1`)}}}
}

// A save that finds the queue of the group full is refused rate_limited with a retry delay of 50 to 100 ms, spread
// at random so the refused clients do not come back together, and nothing of it is written. Over HTTP the refusal is
// a 429 with Retry-After.
func TestSaver_FullQueueAnswersRateLimited_DUR449(t *testing.T) {
	t.Parallel()
	held := &heldSaveStore{started: make(chan struct{}), release: make(chan struct{})}
	s := NewSaver(held)
	limits := saveLimits
	limits.MaxQueue = 1
	s.group = groupcommit.NewLimited(held.SaveWorkflowSteps, limits)
	s.random = func() float64 { return 0.5 }
	caller := Caller{RunID: httpRun, ProjectID: httpProject, Attempt: 1, Claim: 3}
	ctx := t.Context()

	wg := tasks.New(t)
	wg.Go(func() {
		_, err := s.Save(ctx, caller, completedSave("first"))
		assert.NoError(t, err)
	})
	<-held.started
	wg.Go(func() {
		_, err := s.Save(ctx, caller, completedSave("queued"))
		assert.NoError(t, err)
	})
	require.Eventually(t, func() bool { return s.group.Waiting() == 1 }, time.Second, time.Millisecond)

	_, err := s.Save(ctx, caller, completedSave("over"))
	refusal, ok := errors.AsType[*ProtocolError](err)
	require.True(t, ok, "%v", err)
	assert.Equal(t, CodeRateLimited, refusal.Code)
	assert.Equal(t, int64(75), refusal.RetryAfterMs)

	rec := postBody(t, stepRouter(s), bytes.NewReader([]byte(`{"steps":[{"name":"http","type":"run","state":"completed","result":1}]}`)), -2)
	assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
	assert.Equal(t, "1", rec.Header().Get("Retry-After"))
	assert.Contains(t, rec.Body.String(), `"retry_after_ms":75`)

	close(held.release)
	wg.Wait()
}

// postBody posts body as a save. length is the Content-Length: -1 for a chunked body, -2 for the length of body.
func postBody(t *testing.T, h http.Handler, body io.Reader, length int64) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/"+httpRun+"/steps", body)
	if length != -2 {
		req.ContentLength = length
	}
	req.Header.Set("Authorization", "Bearer "+callTokenFor(t, httpRun))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// One project cannot fill the queue of the Saver and get the saves of another refused: a project over its share of
// the queue is answered rate_limited, and a save of another project still gets in.
func TestSaver_OneProjectCannotFillTheQueue_DUR449(t *testing.T) {
	t.Parallel()
	held := &heldSaveStore{started: make(chan struct{}), release: make(chan struct{})}
	s := NewSaver(held)
	a := Caller{RunID: httpRun, ProjectID: httpProject, Attempt: 1, Claim: 3}
	b := Caller{RunID: httpOther, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a62", Attempt: 1, Claim: 3}
	ctx := t.Context()

	wg := tasks.New(t)
	wg.Go(func() {
		_, err := s.Save(ctx, a, completedSave("first"))
		assert.NoError(t, err)
	})
	<-held.started

	// A floods: each save is queued behind the held statement until A is refused.
	refused := make(chan error, 1)
	queued := 0
	for queued < maxQueuedSaves {
		wg.Go(func() {
			if _, err := s.Save(ctx, a, completedSave("flood")); err != nil {
				refused <- err
			}
		})
		var err error
		require.Eventually(t, func() bool {
			select {
			case err = <-refused:
				return true
			default:
				return s.group.Waiting() == queued+1
			}
		}, 5*time.Second, 50*time.Microsecond)
		if err != nil {
			refusal, ok := errors.AsType[*ProtocolError](err)
			require.True(t, ok, "%v", err)
			assert.Equal(t, CodeRateLimited, refusal.Code)
			break
		}
		queued++
	}
	assert.Less(t, queued, maxQueuedSaves, "A was refused before it filled the queue")

	// B still gets in.
	done := make(chan error, 1)
	wg.Go(func() {
		_, err := s.Save(ctx, b, completedSave("other"))
		done <- err
	})
	var bErr error
	require.Eventually(t, func() bool {
		select {
		case bErr = <-done:
			return true
		default:
			return s.group.Waiting() == queued+1
		}
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, bErr, "B was refused")
	assert.Equal(t, maxQueuedSaves/projectQueueShare, queued, "A holds its share of the queue")

	close(held.release)
	wg.Wait()
	assert.NoError(t, <-done)
}
