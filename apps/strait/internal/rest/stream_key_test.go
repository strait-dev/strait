package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// keyStream is a server whose streams read their key again every few milliseconds.
type keyStream struct {
	*sseFixture

	reads atomic.Int64
	// answer is what the database says about the key now.
	answer atomic.Pointer[keyAnswer]
}

type keyAnswer struct {
	key *domain.APIKey
	err error
}

const streamRawKey = "strait_0000000000000000000000000000000000000000000000000000000000000000"

func newKeyStream(t *testing.T) *keyStream {
	t.Helper()
	f := &keyStream{sseFixture: newSSEFixture(t, time.Second)}
	f.server.streamKeyEvery = 20 * time.Millisecond
	live := func() *domain.APIKey {
		return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.PermissionAll}, CreatedAt: time.Now()}
	}
	f.answer.Store(&keyAnswer{key: live()})
	mock, ok := f.server.store.(*APIStoreMock)
	require.True(t, ok)
	mock.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) { return live(), nil }
	mock.TouchAPIKeyLastUsedFunc = func(context.Context, string) error { return nil }
	mock.GetAPIKeyByIDFunc = func(_ context.Context, scope store.ProjectScope, id string) (*domain.APIKey, error) {
		if scope.ProjectID() != "proj-1" || id != "key-1" {
			return nil, store.ErrAPIKeyNotFound
		}
		f.reads.Add(1)
		answer := f.answer.Load()
		return answer.key, answer.err
	}
	return f
}

// withKey opens the stream at path with the key, or with a stream token the key asked for.
func (f *keyStream) withKey(t *testing.T, path string, token bool) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	target := f.url + path
	if token {
		created := httptest.NewRecorder()
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/stream-tokens", http.NoBody)
		request.Header.Set("Authorization", "Bearer "+streamRawKey)
		f.server.ServeHTTP(created, request)
		require.Equal(t, http.StatusCreated, created.Code, created.Body.String())
		var body struct {
			Token string `json:"token"`
		}
		require.NoError(t, json.Unmarshal(created.Body.Bytes(), &body))
		target += "?token=" + url.QueryEscape(body.Token)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	require.NoError(t, err)
	if !token {
		request.Header.Set("Authorization", "Bearer "+streamRawKey)
	}
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	t.Cleanup(func() { _ = response.Body.Close() })
	require.Equal(t, http.StatusOK, response.StatusCode)
	return response
}

func (f *keyStream) waitForReads(t *testing.T, more int64) {
	t.Helper()
	from := f.reads.Load()
	require.Eventually(t, func() bool { return f.reads.Load() >= from+more }, 5*time.Second, 5*time.Millisecond)
}

// EVT-358: an open stream ends when the key it was opened with stops working, also when the key only asked for the
// token of the stream.
func TestEVT358_AStreamEndsWithItsKey(t *testing.T) {
	t.Parallel()
	past := time.Now().Add(-time.Second)
	for name, path := range sseRoutes {
		for how, token := range map[string]bool{"key": false, "stream token": true} {
			for why, answer := range map[string]*keyAnswer{
				"revoked": {key: &domain.APIKey{ID: "key-1", ProjectID: "proj-1", RevokedAt: &past}},
				"expired": {key: &domain.APIKey{ID: "key-1", ProjectID: "proj-1", ExpiresAt: &past}},
				"deleted": {err: store.ErrAPIKeyNotFound},
			} {
				t.Run("EVT-358 "+name+", "+how+" "+why, func(t *testing.T) {
					t.Parallel()
					f := newKeyStream(t)
					response := f.withKey(t, path, token) //nolint:bodyclose // withKey closes the body when the test ends.
					f.waitForReads(t, 2)
					require.Zero(t, f.closed.Load(), "a key that works keeps its stream")

					f.answer.Store(answer)

					requireStreamEnds(t, response)
				})
			}
		}
	}
}

// EVT-358: only what the database says ends a stream. One that cannot read its key stays open and asks again.
func TestEVT358_AStreamOutlivesADatabaseThatDoesNotAnswer(t *testing.T) {
	t.Parallel()
	f := newKeyStream(t)
	response := f.withKey(t, sseRoutes["run status"], false) //nolint:bodyclose // withKey closes the body when the test ends.
	f.answer.Store(&keyAnswer{err: errors.New("connection refused")})
	f.waitForReads(t, 3)
	assert.Zero(t, f.closed.Load(), "the stream is open")

	f.answer.Store(&keyAnswer{err: store.ErrAPIKeyNotFound})
	requireStreamEnds(t, response)
}

// EVT-358: a key is read again within a minute, and a stream that no key opened has none to read.
func TestEVT358_WhenAStreamReadsItsKey(t *testing.T) {
	t.Parallel()
	for range 100 {
		delay := (&Server{}).streamKeyDelay()
		assert.Positive(t, delay)
		assert.LessOrEqual(t, delay+streamKeyTimeout, time.Minute)
	}

	f := newKeyStream(t)
	f.open(t, sseRoutes["run status"]) //nolint:bodyclose // open closes the body when the test ends.
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, f.reads.Load())
}
