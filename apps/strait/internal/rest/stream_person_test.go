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

// personAccess is what the database says about the person of a stream now.
type personAccess struct {
	signedOut   bool
	membership  domain.OrgMembership
	role        *domain.ProjectMemberRole
	permissions []string
	err         error
}

// personStream is a server whose streams read their person again every few milliseconds.
type personStream struct {
	*sseFixture

	issuer sessIssuer
	reads  atomic.Int64
	now    atomic.Pointer[personAccess]
}

func memberAccess() *personAccess {
	return &personAccess{
		membership:  domain.OrgMembership{OrgID: "org-1", Role: domain.OrgRoleMember},
		role:        &domain.ProjectMemberRole{ProjectID: sessTestProject, UserID: sessTestUser, RoleID: "role-viewer"},
		permissions: domain.BuiltInRolePermissions["viewer"],
	}
}

func newPersonStream(t *testing.T) *personStream {
	t.Helper()
	f := &personStream{sseFixture: newSSEFixture(t, time.Second), issuer: newSessIssuer(t)}
	f.server.streamKeyEvery = 20 * time.Millisecond
	f.server.sessions = newSessionVerifier(personConfig(f.issuer))
	f.now.Store(memberAccess())
	mock, ok := f.server.store.(*APIStoreMock)
	require.True(t, ok)
	// The fixture's rows belong to proj-1.
	mock.GetRunFunc = func(_ context.Context, id string) (*domain.JobRun, error) {
		return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: sessTestProject, Status: domain.RunStateRunning, Attempt: 1}, nil
	}
	mock.ListEventTriggersByProjectFunc = waitsOfProject(func(context.Context, string) (*domain.EventTrigger, error) {
		return &domain.EventTrigger{ID: "evt-1", ProjectID: sessTestProject, EventKey: "key-1", Status: domain.EventTriggerStatusWaiting}, nil
	})
	mock.IsSessionRevokedFunc = func(context.Context, string) (bool, error) {
		f.reads.Add(1)
		return f.now.Load().signedOut, f.now.Load().err
	}
	mock.GetOrgMembershipFunc = func(context.Context, store.ProjectScope, string) (domain.OrgMembership, error) {
		return f.now.Load().membership, nil
	}
	mock.GetMemberRoleFunc = func(context.Context, string, string) (*domain.ProjectMemberRole, error) {
		return f.now.Load().role, nil
	}
	mock.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) { return f.now.Load().permissions, nil }
	return f
}

// open opens the stream at path with the session, or with a stream token that the person asked for.
func (f *personStream) open(t *testing.T, path string, token bool) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	session, target := f.issuer.token(t, time.Now()), f.url+path
	if token {
		created := httptest.NewRecorder()
		f.server.ServeHTTP(created, sessRequest(session, http.MethodPost, "/v2/stream-tokens", ""))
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
		request.Header.Set("Authorization", "Bearer "+session)
		request.Header.Set("X-Project-Id", sessTestProject)
	}
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	t.Cleanup(func() { _ = response.Body.Close() })
	require.Equal(t, http.StatusOK, response.StatusCode)
	return response
}

func (f *personStream) waitForReads(t *testing.T, more int64) {
	t.Helper()
	from := f.reads.Load()
	require.Eventually(t, func() bool { return f.reads.Load() >= from+more }, 5*time.Second, 5*time.Millisecond)
}

// EVT-358: an open stream ends when the person who opened it loses what let them in, also when they only asked for the
// token of the stream.
func TestEVT358_AStreamEndsWithTheAccessOfItsPerson(t *testing.T) {
	t.Parallel()
	for name, path := range sseRoutes {
		for how, token := range map[string]bool{"session": false, "stream token": true} {
			for why, change := range map[string]func(*personAccess){
				"signs out":                     func(a *personAccess) { a.signedOut = true },
				"leaves the organization":       func(a *personAccess) { a.membership.Role = "" },
				"loses the role":                func(a *personAccess) { a.role, a.permissions = nil, nil },
				"gets a role that reads no run": func(a *personAccess) { a.permissions = []string{domain.PermissionJobsRead} },
			} {
				t.Run("EVT-358 "+name+", opened with a "+how+", "+why, func(t *testing.T) {
					t.Parallel()
					f := newPersonStream(t)
					response := f.open(t, path, token) //nolint:bodyclose // open closes the body when the test ends.
					f.waitForReads(t, 2)
					require.Zero(t, f.closed.Load(), "a person who is let in keeps the stream")

					access := memberAccess()
					change(access)
					f.now.Store(access)

					requireStreamEnds(t, response)
				})
			}
		}
	}
}

// EVT-358: only what the database says ends the stream of a person.
func TestEVT358_AStreamOfAPersonOutlivesADatabaseThatDoesNotAnswer(t *testing.T) {
	t.Parallel()
	f := newPersonStream(t)
	response := f.open(t, sseRoutes["run status"], false) //nolint:bodyclose // open closes the body when the test ends.
	down := memberAccess()
	down.err = errors.New("connection refused")
	f.now.Store(down)
	f.waitForReads(t, 3)
	assert.Zero(t, f.closed.Load(), "the stream is open")

	gone := memberAccess()
	gone.signedOut = true
	f.now.Store(gone)
	requireStreamEnds(t, response)
}
