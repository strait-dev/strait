package dispatch

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkHTTPClientBurst is a worker pool of 25 calls at once to one endpoint,
// the shape of a busy job. The dials/op metric counts the TCP connections the
// server accepted: each one past the first few is a TCP and TLS handshake the
// idle pool could have saved.
func BenchmarkHTTPClientBurst(b *testing.B) {
	const concurrency = 25
	for _, perHost := range []int{0, concurrency} {
		name := "default"
		if perHost > 0 {
			name = "sized"
		}
		b.Run(name, func(b *testing.B) {
			var dials atomic.Int64
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(time.Millisecond)
				w.WriteHeader(http.StatusOK)
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					dials.Add(1)
				}
			}
			server.StartTLS()
			b.Cleanup(server.Close)

			client := NewHTTPClient(HTTPClientConfig{AllowPrivateEndpoints: true, MaxIdleConnsPerHost: perHost})
			transport := unwrapTransport(b, client.Transport)
			transport.TLSClientConfig.InsecureSkipVerify = true
			b.Cleanup(transport.CloseIdleConnections)

			b.ReportAllocs()
			var wg sync.WaitGroup
			calls := make(chan struct{})
			for range concurrency {
				wg.Go(func() {
					for range calls {
						req, err := http.NewRequestWithContext(b.Context(), http.MethodGet, server.URL, http.NoBody)
						if err != nil {
							b.Error(err)
							return
						}
						resp, err := client.Do(req)
						if err != nil {
							b.Error(err)
							return
						}
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
					}
				})
			}
			b.ResetTimer()
			for b.Loop() {
				calls <- struct{}{}
			}
			close(calls)
			wg.Wait()
			b.ReportMetric(float64(dials.Load())/float64(b.N), "dials/op")
		})
	}
}

func unwrapTransport(b *testing.B, rt http.RoundTripper) *http.Transport {
	b.Helper()
	for {
		if transport, ok := rt.(*http.Transport); ok {
			return transport
		}
		wrapper, ok := rt.(interface{ Unwrap() http.RoundTripper })
		if !ok {
			b.Fatalf("transport %T does not wrap an *http.Transport", rt)
		}
		rt = wrapper.Unwrap()
	}
}

func TestNewHTTPClientSizesIdleConnections(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		perHost     int
		wantPerHost int
		wantTotal   int
	}{
		{name: "unset keeps the default", perHost: 0, wantPerHost: 10, wantTotal: 100},
		{name: "negative keeps the default", perHost: -3, wantPerHost: 10, wantTotal: 100},
		{name: "below the total keeps the total", perHost: 25, wantPerHost: 25, wantTotal: 100},
		{name: "above the total raises the total", perHost: 400, wantPerHost: 400, wantTotal: 400},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			wrapper, ok := NewHTTPClient(HTTPClientConfig{MaxIdleConnsPerHost: tc.perHost}).Transport.(interface{ Unwrap() http.RoundTripper })
			if !ok {
				t.Fatal("transport does not wrap the guarded transport")
			}
			transport, ok := wrapper.Unwrap().(*http.Transport)
			if !ok {
				t.Fatal("wrapped transport is not an *http.Transport")
			}
			if transport.MaxIdleConnsPerHost != tc.wantPerHost || transport.MaxIdleConns != tc.wantTotal {
				t.Fatalf("idle per host %d total %d, want %d and %d",
					transport.MaxIdleConnsPerHost, transport.MaxIdleConns, tc.wantPerHost, tc.wantTotal)
			}
		})
	}
}
