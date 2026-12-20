package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// fakeEventStoreLimit is a project with stored events against a stored_events limit.
type fakeEventStoreLimit struct {
	events usage.StoredEvents
}

func (f *fakeEventStoreLimit) AdmitStoredEvents(_ context.Context, _ usage.DBTX, projectID string) error {
	if !f.events.Full() {
		return nil
	}
	return &usage.OverLimitError{
		ProjectID: projectID, Kind: string(usage.LimitStoredEvents), Limit: f.events.Limit, Used: f.events.Stored,
	}
}

func (f *fakeEventStoreLimit) StoredEvents(context.Context, usage.DBTX, string) (usage.StoredEvents, error) {
	return f.events, nil
}

func eventSenderContext(t *testing.T, projectID string) context.Context {
	t.Helper()
	ctx := context.WithValue(t.Context(), ctxProjectIDKey, projectID)
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionJobsTrigger, domain.PermissionJobsRead})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	return context.WithValue(ctx, ctxActorIDKey, "apikey:test-key")
}

// A project at its stored_events limit gets 429 with the kind of the limit and its reason from every public
// route that stores an event, and nothing is stored. Under the limit the event is stored.
func TestStoredEventsLimit_SendRoutesAnswer429AtTheLimit_EVT354(t *testing.T) {
	t.Parallel()

	project := uuid.NewString()
	var keyed, prefixed int
	mock := &APIStoreMock{
		SendKeyEventFunc: func(context.Context, store.ProjectScope, *domain.KeyEvent) error {
			keyed++
			return nil
		},
		SendPrefixEventsFunc: func(context.Context, store.ProjectScope, string, string, *domain.KeyEvent) (store.PrefixSend, error) {
			prefixed++
			return store.PrefixSend{Sent: 1}, nil
		},
	}
	srv := newTestServer(t, mock, nil, nil)
	limit := &fakeEventStoreLimit{events: usage.StoredEvents{Stored: 10, Limit: 10, Limited: true}}
	srv.eventStoreLimit = limit
	ctx := eventSenderContext(t, project)

	_, err := srv.handleSendEvents(ctx, &SendEventsInput{Body: SendEventsRequest{Key: "order.paid"}})
	assertStoredEventsRefusal(t, err)
	_, err = srv.handleSendEvents(ctx, &SendEventsInput{Body: SendEventsRequest{KeyPrefix: "order."}})
	assertStoredEventsRefusal(t, err)
	assert.Zero(t, keyed+prefixed, "a refused event is not stored")

	limit.events.Stored = 9
	_, err = srv.handleSendEvents(ctx, &SendEventsInput{Body: SendEventsRequest{Key: "order.paid"}})
	require.NoError(t, err)
	assert.Equal(t, 1, keyed)

	storage, err := srv.handleGetEventStorage(ctx, &GetEventStorageInput{})
	require.NoError(t, err)
	require.NotNil(t, storage.Body.Limit)
	assert.Equal(t, EventStorageResponse{Stored: 9, Limit: storage.Body.Limit, Full: false}, storage.Body)
	assert.Equal(t, int64(10), *storage.Body.Limit)
}

func assertStoredEventsRefusal(t *testing.T, err error) {
	t.Helper()
	var refusal *typedAPIError
	require.ErrorAs(t, err, &refusal, "want a typed refusal")
	assert.Equal(t, http.StatusTooManyRequests, refusal.status)
	assert.Equal(t, ErrorCodeLimitExceeded, refusal.apiError.Code)
	assert.Equal(t, string(usage.LimitStoredEvents), refusal.apiError.Kind)
	require.NotNil(t, refusal.apiError.Limit)
	assert.Equal(t, int64(10), *refusal.apiError.Limit)
	assert.Contains(t, refusal.apiError.Message, "stored events")
}

// The storage route says null for a project whose limit config lifted.
func TestStoredEventsLimit_StorageRouteWithoutALimit_EVT354(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	srv.eventStoreLimit = &fakeEventStoreLimit{events: usage.StoredEvents{Stored: 3}}
	storage, err := srv.handleGetEventStorage(eventSenderContext(t, uuid.NewString()), &GetEventStorageInput{})
	require.NoError(t, err)
	assert.Equal(t, EventStorageResponse{Stored: 3}, storage.Body)
}
