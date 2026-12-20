package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// eventBatchStore records the batches the events route writes and keeps at most
// kept events of each.
type eventBatchStore struct {
	*APIStoreMock

	kept    int
	batches [][]*domain.RunEvent
	attempt int
}

func (s *eventBatchStore) InsertEventsForActiveRun(_ context.Context, _ store.ProjectScope, _ string, events []*domain.RunEvent, attempt int) (int, error) {
	s.batches = append(s.batches, events)
	s.attempt = attempt
	return min(s.kept, len(events)), nil
}

type batchPublisher struct {
	mockPublisher

	batches [][]pubsub.PubSubMessage
}

func (p *batchPublisher) PublishBatch(_ context.Context, messages []pubsub.PubSubMessage) error {
	p.batches = append(p.batches, messages)
	return nil
}

func TestSDKEventBatch(t *testing.T) {
	t.Parallel()

	post := func(t *testing.T, ms APIStore, pub pubsub.Publisher, body string) *httptest.ResponseRecorder {
		t.Helper()
		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:  ms,
			Queue:  &mockQueue{},
			PubSub: pub,
		})
		closeOnCleanup(t, srv)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/events", "run-1", body))
		return rec
	}

	t.Run("SDK-089 a batch is written once in order and published together", func(t *testing.T) {
		t.Parallel()
		ms := &eventBatchStore{APIStoreMock: &APIStoreMock{}, kept: 10}
		pub := &batchPublisher{}

		rec := post(t, ms, pub, `{"events":[{"message":"first"},{"type":"progress","level":"warn","message":"second","data":{"n":2}}]}`)

		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.JSONEq(t, `{"accepted":2,"dropped":0}`, rec.Body.String())
		require.Len(t, ms.batches, 1)
		require.Len(t, ms.batches[0], 2)
		first, second := ms.batches[0][0], ms.batches[0][1]
		assert.Equal(t, domain.EventLog, first.Type)
		assert.Equal(t, "info", first.Level)
		assert.JSONEq(t, `{}`, string(first.Data))
		assert.Equal(t, domain.EventProgress, second.Type)
		assert.Equal(t, "warn", second.Level)
		assert.JSONEq(t, `{"n":2}`, string(second.Data))
		assert.Equal(t, 1, ms.attempt, "the write is fenced to the token's attempt")
		require.Len(t, pub.batches, 1)
		require.Len(t, pub.batches[0], 2)
		assert.Contains(t, string(pub.batches[0][1].Data), "second")
	})

	t.Run("RUNS-095 events past the timeline cap are reported as dropped", func(t *testing.T) {
		t.Parallel()
		ms := &eventBatchStore{APIStoreMock: &APIStoreMock{}, kept: 1}

		rec := post(t, ms, &mockPublisher{}, `{"events":[{"message":"a"},{"message":"b"},{"message":"c"}]}`)

		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.JSONEq(t, `{"accepted":1,"dropped":2}`, rec.Body.String())
	})

	for name, body := range map[string]string{
		"an empty batch":               `{"events":[]}`,
		"a batch without events":       `{}`,
		"a batch of 501":               `{"events":[` + strings.Repeat(`{"message":"x"},`, 500) + `{"message":"x"}]}`,
		"an event without its message": `{"events":[{"message":"ok"},{"level":"info"}]}`,
	} {
		t.Run("SDK-089 "+name+" is rejected and nothing is written", func(t *testing.T) {
			t.Parallel()
			ms := &eventBatchStore{APIStoreMock: &APIStoreMock{}, kept: 10}

			rec := post(t, ms, &mockPublisher{}, body)

			assert.Equal(t, http.StatusUnprocessableEntity, rec.Code, rec.Body.String())
			assert.Empty(t, ms.batches)
		})
	}
}
