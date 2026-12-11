package logdrain

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// privateDrainServer is a collector on loopback, the private destination every
// test below tries to reach. hits counts the requests that arrived.
func privateDrainServer(t *testing.T) (endpoint string, port string, hits *atomic.Int32) {
	t.Helper()
	hits = &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	return server.URL, u.Port(), hits
}

func listAllowed(t *testing.T, entries ...string) *httputil.PrivateAllowlist {
	t.Helper()
	allow, err := httputil.ParsePrivateAllowlist(entries)
	require.NoError(t, err)
	return allow
}

func sendOne(svc *Service, endpoint string) error {
	return svc.DrainRunEvents(context.Background(),
		&domain.LogDrain{ID: "drain-private", EndpointURL: endpoint, AuthType: "none"},
		[]domain.RunEvent{{ID: "evt-1", RunID: "run-1"}})
}

func TestDrainRunEvents_ListedPrivateEndpointIsDelivered_EVT271(t *testing.T) {
	t.Parallel()

	endpoint, _, hits := privateDrainServer(t)

	svc := NewService(httputil.Allowing(listAllowed(t, "127.0.0.0/8")))
	require.NoError(t, sendOne(svc, endpoint))
	assert.Equal(t, int32(1), hits.Load(), "the collector received the batch")
}

func TestDrainRunEvents_UnlistedPrivateEndpointIsRefused_EVT272(t *testing.T) {
	t.Parallel()

	endpoint, _, hits := privateDrainServer(t)

	t.Run("EVT-272 a list that does not cover the endpoint refuses it", func(t *testing.T) {
		t.Parallel()

		svc := NewService(httputil.Allowing(listAllowed(t, "10.20.0.0/16")))
		err := sendOne(svc, endpoint)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "drain endpoint rejected")
		assert.Zero(t, hits.Load(), "no request reached the collector")
	})

	t.Run("EVT-272 no list keeps the refusal", func(t *testing.T) {
		t.Parallel()

		err := sendOne(NewService(httputil.Strict()), endpoint)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "drain endpoint rejected")
		assert.Zero(t, hits.Load())
	})
}

//nolint:paralleltest,tparallel // swaps process state through httputil.SetLookupHostForTest
func TestDrainRunEvents_NameResolvingIntoListedRange_EVT273(t *testing.T) {
	_, port, hits := privateDrainServer(t)
	resolved := "127.0.0.1"
	t.Cleanup(httputil.SetLookupHostForTest(func(host string) ([]string, error) {
		if host != "collector.corp.test" {
			return nil, assert.AnError
		}
		return []string{resolved}, nil
	}))
	endpoint := "http://collector.corp.test:" + port + "/drain"

	t.Run("EVT-273 a name whose answer is in the list is delivered to", func(t *testing.T) {
		svc := NewService(httputil.Allowing(listAllowed(t, "127.0.0.0/8")))
		require.NoError(t, sendOne(svc, endpoint))
		assert.Equal(t, int32(1), hits.Load())
	})

	t.Run("EVT-273 the same name pointed outside the list at send time is refused", func(t *testing.T) {
		svc := NewService(httputil.Allowing(listAllowed(t, "10.20.0.0/16")))
		err := sendOne(svc, endpoint)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "resolves to private")
		assert.Equal(t, int32(1), hits.Load(), "no second request")
	})
}

//nolint:paralleltest,tparallel // swaps process state through httputil.SetLookupHostForTest
func TestDrainRunEvents_RebindingAfterValidationIsRefusedAtDial_EVT273(t *testing.T) {
	_, port, hits := privateDrainServer(t)
	var lookups atomic.Int32
	t.Cleanup(httputil.SetLookupHostForTest(func(string) ([]string, error) {
		if lookups.Add(1) == 1 {
			return []string{"127.0.0.1"}, nil
		}
		return []string{"10.99.0.1"}, nil
	}))

	svc := NewService(httputil.Allowing(listAllowed(t, "127.0.0.0/8")))
	err := sendOne(svc, "http://rebind.corp.test:"+port+"/drain")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ssrf: host resolves to private address")
	assert.Equal(t, int32(2), lookups.Load(), "the guard looked the name up again when it dialed")
	assert.Zero(t, hits.Load(), "the rebound address was never dialed")
}
