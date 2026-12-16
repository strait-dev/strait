package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func benchSteps(n int) []StepWrite {
	steps := make([]StepWrite, n)
	for i := range steps {
		ms := int64(250)
		steps[i] = StepWrite{
			Branch: "0.1", Name: fmt.Sprintf("charge-%d", i), Counter: i, Type: typeRun, State: stateCompleted, Attempt: 1,
			TookMS: 12, Result: jsontext.Value(`{"id":"ch_1","amount":1999,"currency":"usd","lines":[1,2,3]}`),
		}
		if i%3 == 2 {
			steps[i].State, steps[i].Result = stateWaiting, nil
			steps[i].Wait = &WaitBody{MS: &ms}
		}
	}
	return steps
}

func encodeSteps(tb testing.TB, steps []StepWrite) [][]byte {
	tb.Helper()
	raws := make([][]byte, len(steps))
	for i := range steps {
		raw, err := encode(&steps[i])
		require.NoError(tb, err)
		raws[i] = raw
	}
	return raws
}

// A save request built from steps written once has the bytes encode writes for the whole request, so the bytes
// sent again after a failure are the same.
func TestSaveBody_IsWhatEncodeWrites(t *testing.T) {
	t.Parallel()
	zero, three := 0, 3
	for _, met := range []*int{nil, &zero, &three} {
		for _, seen := range []int{0, 5} {
			for _, n := range []int{1, 3, 7} {
				steps := benchSteps(n)
				want, err := encode(&SaveRequest{Met: met, Seen: seen, Steps: steps})
				require.NoError(t, err)
				assert.Equal(t, string(want), string(saveBody(met, seen, encodeSteps(t, steps))), "met %v seen %d steps %d", met, seen, n)
			}
		}
	}
}

// A handler without a client of the caller's talks to the API through a transport that keeps as many
// connections as it expects requests at once.
func TestNewHandler_ClientKeepsAConnectionForEachRequestAtOnce(t *testing.T) {
	t.Parallel()
	for concurrency, want := range map[int]int{0: DefaultConcurrency, 16: 16, 500: 500} {
		h := NewHandler(Options{Concurrency: concurrency})
		transport, ok := h.client.Transport.(*http.Transport)
		require.True(t, ok)
		assert.Equal(t, want, transport.MaxIdleConnsPerHost)
		assert.Equal(t, want, transport.MaxIdleConns)
		assert.NotNil(t, transport.Proxy, "the defaults of net/http are kept")
	}
	own := &http.Client{}
	assert.Same(t, own, NewHandler(Options{HTTPClient: own, Concurrency: 16}).client, "a client of the caller is used as it is")
}

// BenchmarkSaveRequestBody is the encoding of one save request of 8 steps: each step encoded for its size and the
// request encoded again, as the client did, and the request built from the steps written once.
func BenchmarkSaveRequestBody(b *testing.B) {
	steps := benchSteps(8)
	met := 4
	b.Run("encode_twice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			encodeSteps(b, steps)
			if _, err := encode(&SaveRequest{Met: &met, Seen: 2, Steps: steps}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("encode_once", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			saveBody(&met, 2, encodeSteps(b, steps))
		}
	})
}

// BenchmarkConcurrentSaves sends saves from 64 goroutines to an API over TLS: through the transport of net/http,
// which keeps 2 idle connections for a host, and through the one of a handler, sized to its concurrency. It
// reports the connections the API accepted for every 1,000 saves.
func BenchmarkConcurrentSaves(b *testing.B) {
	var conns atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		_, _ = w.Write([]byte(`{"saved":[]}`))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()
	tls := server.Client().Transport.(*http.Transport).TLSClientConfig
	body := []byte(strings.Repeat("x", 512))

	for name, client := range map[string]func() *http.Client{
		"net_http_transport": func() *http.Client {
			transport := &http.Transport{TLSClientConfig: tls, ForceAttemptHTTP2: false}
			return &http.Client{Transport: transport}
		},
		"sized_transport": func() *http.Client {
			client := newAPIClient(0)
			client.Transport.(*http.Transport).TLSClientConfig = tls
			client.Transport.(*http.Transport).ForceAttemptHTTP2 = false
			return client
		},
	} {
		b.Run(name, func(b *testing.B) {
			transport := &HTTPTransport{API: server.URL, Client: client(), RunID: "run_1", Token: "t"}
			conns.Store(0)
			b.SetParallelism(16)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					status, _, err := transport.Save(context.Background(), body)
					if err != nil || status != http.StatusOK {
						b.Errorf("save: %d %v", status, err)
						return
					}
				}
			})
			b.ReportMetric(float64(conns.Load())*1000/float64(b.N), "conns/1k_saves")
		})
	}
}
