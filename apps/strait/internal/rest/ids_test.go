package rest

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A new path parameter has a prefix in pathIDs, or is named as text.
func TestREST029_EveryPathIDHasAPrefix(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for _, op := range mountedTable(t).ops {
		for _, name := range pathParamNames(op.path) {
			seen[name] = true
			id, ok := pathIDs[name]
			if isTextPathParam(name) {
				assert.False(t, ok, "%s is both text and an id", name)
				continue
			}
			if assert.True(t, ok, "%s: give %s a prefix in pathIDs", op.name(), name) {
				assert.NotEmpty(t, id.prefix.Table(), "%s: the prefix %q is not declared", name, id.prefix)
				assert.NotEmpty(t, id.missing, name)
			}
		}
	}
	for _, route := range approvedRoutes(t) {
		for _, name := range pathParamNames(route.path) {
			seen[name] = true
		}
	}
	for name := range pathIDs {
		assert.True(t, seen[name], "no route has %s: take it out of pathIDs", name)
	}
}

func TestREST029_PathTakesItsOwnPrefix(t *testing.T) {
	t.Parallel()
	for name, id := range pathIDs {
		want := uuid.Must(uuid.NewV7())
		public, err := domain.EncodeID(id.prefix, want)
		require.NoError(t, err, name)

		got, err := uuidOfPathID(name, public)
		require.NoError(t, err, name)
		assert.Equal(t, want.String(), got, name)

		got, err = uuidOfPathID(name, strings.ToUpper(want.String()))
		if id.bare {
			require.NoError(t, err, name)
			assert.Equal(t, want.String(), got, name)
		} else {
			require.ErrorIs(t, err, errNotAnID, name)
		}
	}

	_, err := uuidOfPathID("state_key", uuid.NewString())
	require.ErrorIs(t, err, errNotAnID)
}

func TestREST030_PathRefusesAnotherPrefix(t *testing.T) {
	t.Parallel()
	database := &Server{txPool: noPool{}}
	public := func(prefix domain.IDPrefix) string {
		id, err := domain.EncodeID(prefix, uuid.Must(uuid.NewV7()))
		require.NoError(t, err)
		return id
	}

	for path, missing := range map[string]string{
		"/grouped/" + public(domain.IDPrefixJob):                                              "run not found",
		"/jobs/" + public(domain.IDPrefixRun):                                                 "job not found",
		"/jobs/" + public(domain.IDPrefixJob) + "/versions/" + public(domain.IDPrefixJob):     "job version not found",
		"/runs/" + public(domain.IDPrefixRun) + "/deps/" + public(domain.IDPrefixEnvironment): "job dependency not found",
	} {
		method := http.MethodGet
		if strings.HasPrefix(path, "/grouped/") {
			method = http.MethodPost
		}
		rec, call := servePathID(database, method, path)
		require.Equal(t, http.StatusNotFound, rec.Code, path)
		assert.Equal(t, APIError{Code: ErrorCodeNotFound, Message: missing}, decodeAPIError(t, rec), path)
		assert.Zero(t, call.handled, path)
	}

	// Text that is the id of nothing at all stays a 400.
	for _, text := range []string{"thing_01ma47ahe7fhfrztc0j3r8me8g", "job_1", "JOB_01ma47ahe7fhfrztc0j3r8me8g", public(domain.IDPrefixRun) + "0"} {
		rec, call := servePathID(database, http.MethodGet, "/jobs/"+text)
		require.Equal(t, http.StatusBadRequest, rec.Code, text)
		assert.Equal(t, APIError{Code: ErrorCodeBadRequest, Message: store.MalformedIDMessage}, decodeAPIError(t, rec), text)
		assert.Zero(t, call.handled, text)
	}
}

// An operation with an id in its path names the 404 of the id of another kind.
func TestREST030_RoutesDeclareTheirNotFound(t *testing.T) {
	t.Parallel()
	for _, op := range mountedTable(t).ops {
		if !op.refusesPathIDs() {
			continue
		}
		declared := slices.Contains(op.errors, CodeNotFound) || slices.Contains(op.errors, CodeAny)
		assert.True(t, declared, "%s (%s)", op.name(), op.id)
	}
}
