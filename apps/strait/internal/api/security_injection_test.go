package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secInjectionPayloads are strings a client sends hoping one reaches a query,
// a log line, or a shell unescaped.
var secInjectionPayloads = []string{
	`' OR '1'='1`,
	`'; DROP TABLE job_runs; --`,
	`" OR ""="`,
	`1; SELECT pg_sleep(30)--`,
	`' UNION SELECT NULL,secret_key FROM api_keys--`,
	`\' OR 1=1 --`,
	`created_at; DELETE FROM jobs`,
	`$1`,
	"a\x00b'--",
	`%27%20OR%201%3D1`,
}

// secInjectionDatabaseText matches the wording a database driver puts in an
// error: none of it may reach a client.
var secInjectionDatabaseText = regexp.MustCompile(`(?i)(sqlstate|syntax error at or near|unterminated quoted|pq: |pgx|relation ".*" does not exist|violates .* constraint|column ".*" does not exist|ERROR: )`)

// secInjectionReplaceStrings walks a JSON document and replaces every string
// that is not an identifier of the caller with value.
func secInjectionReplaceStrings(v any, value string) any {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			if strings.Contains(strings.ToLower(k), "project") {
				continue
			}
			x[k] = secInjectionReplaceStrings(child, value)
		}
		return x
	case []any:
		for i, child := range x {
			x[i] = secInjectionReplaceStrings(child, value)
		}
		return x
	case string:
		return value
	default:
		return v
	}
}

func secInjectionPath(route, value string) string {
	var b strings.Builder
	for seg := range strings.SplitSeq(route, "/") {
		if seg == "" {
			continue
		}
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			if strings.Contains(strings.ToLower(seg), "project") {
				b.WriteString("/" + secSweepOwner)
			} else {
				b.WriteString("/" + url.PathEscape(value))
			}
			continue
		}
		b.WriteString("/" + seg)
	}
	return b.String()
}

// TestSecurityInjectionPayloads sends injection strings through every place a
// route reads text from: the path, the query string, and the body. A route
// may refuse the input, but it must not fail with a server error the plain
// request did not have, and no response may carry database error text.
//
//nolint:tparallel // the cases read the calls of the store the server shares.
func TestSecurityInjectionPayloads(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)
	bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
	bodies.projectValue = secSweepOwner
	routes := secSweepRoutes(t, srv)
	require.Greater(t, len(routes), 100)

	baseline := map[string]int{}
	for _, rt := range routes {
		if secSecretsStream(rt.Route) {
			continue
		}
		baseline[secSweepName(rt)] = secSweepRun(t, srv, st, bodies, rt, secSweepOwner).code
	}

	send := func(rt secSweepRoute, target, body string) (int, string) {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, secSweepRequest(rt.Method, target, secSweepOwner, body))
		return w.Code, w.Body.String()
	}

	check := func(t *testing.T, surface string, build func(rt secSweepRoute, payload string) (target, body string, ok bool)) {
		t.Helper()
		sent := 0
		for _, rt := range routes {
			if secSecretsStream(rt.Route) {
				continue
			}
			for _, payload := range secInjectionPayloads {
				target, body, ok := build(rt, payload)
				if !ok {
					continue
				}
				sent++
				code, text := send(rt, target, body)
				assert.NotRegexp(t, secInjectionDatabaseText, text, "%s %s: database text in the response", secSweepName(rt), surface)
				if code >= 500 && baseline[secSweepName(rt)] < 500 {
					t.Errorf("%s %s: payload %q turned a %d into a %d", secSweepName(rt), surface, payload, baseline[secSweepName(rt)], code)
				}
			}
		}
		assert.Greater(t, sent, 100, "the %s sweep must reach routes", surface)
	}

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-066 injection strings in a path value", func(t *testing.T) {
		check(t, "path", func(rt secSweepRoute, payload string) (string, string, bool) {
			if !strings.Contains(rt.Route, "{") {
				return "", "", false
			}
			return secInjectionPath(rt.Route, payload), bodies.forRoute(rt.Method, rt.Route), true
		})
	})

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-066 injection strings in query parameters, sort, and filters", func(t *testing.T) {
		keys := []string{"q", "search", "name", "status", "sort", "sort_by", "order", "order_by", "filter", "cursor", "limit", "cron", "tag", "type", "environment", "from", "to"}
		check(t, "query", func(rt secSweepRoute, payload string) (string, string, bool) {
			if rt.Method != http.MethodGet {
				return "", "", false
			}
			path, _ := secSweepPath(rt.Route)
			q := url.Values{}
			for _, k := range keys {
				q.Set(k, payload)
			}
			return path + "?" + q.Encode(), "", true
		})
	})

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-066 injection strings in every body field", func(t *testing.T) {
		check(t, "body", func(rt secSweepRoute, payload string) (string, string, bool) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				return "", "", false
			}
			raw := bodies.forRoute(rt.Method, rt.Route)
			if raw == "" {
				return "", "", false
			}
			var doc any
			if json.Unmarshal([]byte(raw), &doc) != nil {
				return "", "", false
			}
			out, err := json.Marshal(secInjectionReplaceStrings(doc, payload))
			if err != nil {
				return "", "", false
			}
			path, _ := secSweepPath(rt.Route)
			return path, string(out), true
		})
	})

	//nolint:paralleltest // the cases read the calls of the store the server shares.
	t.Run("SEC-066 a payload never becomes part of a statement name or a call the plain request did not make", func(t *testing.T) {
		rt := secSweepRoute{Method: http.MethodGet, Route: "/v1/jobs"}
		start := st.callCount()
		send(rt, "/v1/jobs?sort="+url.QueryEscape(secInjectionPayloads[6]), "")
		st.mu.Lock()
		defer st.mu.Unlock()
		for _, c := range st.calls[start:] {
			assert.NotContains(t, c.Method, "DROP")
			assert.NotContains(t, c.Method, "DELETE")
		}
	})
}

// secProtocolServer starts the API behind a real HTTP server, so the
// standard library's parser sees the bytes a client sends.
func secProtocolServer(t *testing.T) (addr string, st *secSweepStore) {
	t.Helper()
	srv, st := newSecSweepServer(t)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://"), st
}

// secProtocolExchange writes raw bytes to addr and returns the responses the
// server sends before it closes the connection or goes quiet.
func secProtocolExchange(t *testing.T, addr, raw string) []*http.Response {
	t.Helper()
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	go func() { _, _ = io.WriteString(conn, raw) }()

	var responses []*http.Response
	br := bufio.NewReader(conn)
	for range 4 {
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			break
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		responses = append(responses, resp) //nolint:bodyclose // secProtocolExchange drains and closes every body.
	}
	return responses
}

const secProtocolAuth = "X-Internal-Secret: test-secret-value\r\nX-Project-Id: " + secSweepOwner + "\r\n"

// TestSecurityProtocolAbuse sends malformed and ambiguous HTTP and checks the
// server refuses it before a handler runs.
func TestSecurityProtocolAbuse(t *testing.T) {
	t.Parallel()

	addr, st := secProtocolServer(t)

	refused := func(t *testing.T, raw string, want ...int) {
		t.Helper()
		start := st.callCount()
		responses := secProtocolExchange(t, addr, raw) //nolint:bodyclose // secProtocolExchange drains and closes every body.
		require.NotEmpty(t, responses, "the server must answer, not hang")
		assert.Contains(t, want, responses[0].StatusCode)
		assert.Zero(t, st.callCount()-start, "a refused request must not reach the store")
	}

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 an oversize header block is refused with 431", func(t *testing.T) {
		raw := "GET /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth +
			"X-Big: " + strings.Repeat("A", 2<<20) + "\r\n\r\n"
		refused(t, raw, http.StatusRequestHeaderFieldsTooLarge)
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 a request line over the limit is refused", func(t *testing.T) {
		raw := "GET /v1/jobs?" + strings.Repeat("a=b&", 400000) + " HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth + "\r\n"
		refused(t, raw, http.StatusRequestHeaderFieldsTooLarge, http.StatusRequestURITooLong)
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 two different Content-Length values are refused", func(t *testing.T) {
		raw := "POST /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth +
			"Content-Type: application/json\r\nContent-Length: 2\r\nContent-Length: 40\r\n\r\n{}"
		refused(t, raw, http.StatusBadRequest)
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 a non-numeric Content-Length is refused", func(t *testing.T) {
		raw := "POST /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth +
			"Content-Type: application/json\r\nContent-Length: 0x10\r\n\r\n{}"
		refused(t, raw, http.StatusBadRequest)
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 an unknown transfer encoding is refused", func(t *testing.T) {
		raw := "POST /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth +
			"Content-Type: application/json\r\nTransfer-Encoding: xchunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n"
		refused(t, raw, http.StatusBadRequest, http.StatusNotImplemented)
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 Content-Length with Transfer-Encoding is framed by the chunks, as RFC 9112 requires", func(t *testing.T) {
		// A front end that frames by Content-Length would read the trailing
		// bytes as the body of the POST. The server must frame by the chunks,
		// so the POST ends at the zero chunk and its body is empty: the
		// create is refused and nothing is written.
		start := st.callCount()
		trailing := "GET /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth + "\r\n"
		raw := "POST /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth +
			"Content-Type: application/json\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n" +
			"0\r\n\r\n" + trailing
		responses := secProtocolExchange(t, addr, raw) //nolint:bodyclose // secProtocolExchange drains and closes every body.
		require.Len(t, responses, 2, "one answer for the POST and one for the pipelined GET")
		assert.GreaterOrEqual(t, responses[0].StatusCode, 400, "the POST has an empty body")
		assert.Empty(t, st.mutationsSince(start))
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 a NUL byte or a bare CR in a header value is refused", func(t *testing.T) {
		for _, value := range []string{"a\x00b", "a\rb"} {
			raw := "GET /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth + "X-Custom: " + value + "\r\n\r\n"
			refused(t, raw, http.StatusBadRequest)
		}
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 a space before the colon in a header name is refused", func(t *testing.T) {
		raw := "GET /v1/jobs HTTP/1.1\r\nHost: x\r\n" + secProtocolAuth + "X-Custom : a\r\n\r\n"
		refused(t, raw, http.StatusBadRequest)
	})

	//nolint:paralleltest // counts the calls on the store the server shares.
	t.Run("SEC-067 a missing Host header on HTTP/1.1 is refused", func(t *testing.T) {
		raw := "GET /v1/jobs HTTP/1.1\r\n" + secProtocolAuth + "\r\n"
		refused(t, raw, http.StatusBadRequest)
	})

	t.Run("SEC-067 a body with an unsupported content type is refused and writes nothing", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecSweepServer(t)
		for _, ct := range []string{
			"text/plain", "application/xml", "application/x-www-form-urlencoded",
			"multipart/form-data", "application/json;;;", "text/html; charset=utf-7", "",
		} {
			start := st.callCount()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(`{"name":"x","slug":"x","endpoint_url":"https://example.com"}`))
			r.Header.Set("X-Internal-Secret", "test-secret-value")
			r.Header.Set("X-Project-Id", secSweepOwner)
			if ct != "" {
				r.Header.Set("Content-Type", ct)
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			assert.GreaterOrEqual(t, w.Code, 400, "content type %q", ct)
			assert.Less(t, w.Code, 500, "content type %q", ct)
			assert.Empty(t, st.mutationsSince(start), "content type %q must not write", ct)
		}
	})

	t.Run("SEC-067 a method override header does not change the method", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecSweepServer(t)
		for _, h := range []string{"X-HTTP-Method-Override", "X-HTTP-Method", "X-Method-Override"} {
			start := st.callCount()
			r := authedProjectRequest(http.MethodGet, "/v1/jobs", "", secSweepOwner)
			r.Header.Set(h, "DELETE")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			assert.Empty(t, st.mutationsSince(start), "%s must be ignored", h)
		}
	})

	t.Run("SEC-067 a forged Host or forwarding header is not echoed into a redirect or body", func(t *testing.T) {
		t.Parallel()

		srv, _ := newSecSweepServer(t)
		r := authedProjectRequest(http.MethodGet, "/v1/jobs/", "", secSweepOwner)
		r.Host = "evil.example"
		r.Header.Set("X-Forwarded-Host", "evil.example")
		r.Header.Set("X-Forwarded-Proto", "javascript")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		assert.NotContains(t, w.Header().Get("Location"), "evil.example")
		assert.NotContains(t, w.Body.String(), "evil.example")
	})
}

// TestSecurityLogInjection checks that text a client controls cannot start a
// new log line or forge a log entry.
//
//nolint:paralleltest // swaps the process default logger.
func TestSecurityLogInjection(t *testing.T) {
	const marker = "FORGED-LOG-ENTRY"
	forged := "x\n" + `{"time":"2026-01-01T00:00:00Z","level":"ERROR","msg":"` + marker + `"}` + "\r\n"

	t.Run("SEC-068 CR and LF in request fields stay inside one escaped log line", func(t *testing.T) {
		logs := secSecretsCaptureLogs(t)
		srv, _ := newSecSecretsServer(t)

		for _, target := range []string{
			"/v1/jobs?name=" + url.QueryEscape(forged),
			"/v1/" + url.PathEscape(forged),
			"/v1/jobs/" + url.PathEscape(forged),
		} {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
			r.Header.Set("User-Agent", forged)
			r.Header.Set("X-Request-ID", forged)
			r.Header.Set("X-Forwarded-For", forged)
			r.Header.Set("Referer", forged)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
		}

		text := logs.String()
		require.NotEmpty(t, text, "the request log must record these requests")
		mentioned := false
		for line := range strings.SplitSeq(strings.TrimRight(text, "\n"), "\n") {
			var entry map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &entry), "every log line is one JSON object: %q", line)
			assert.NotEqual(t, marker, entry["msg"], "a client value became its own log entry")
			if strings.Contains(line, marker) {
				mentioned = true
			}
		}
		assert.True(t, mentioned, "the request log must record at least one of the values, escaped")
	})

	t.Run("SEC-068 CR and LF in a value that fails validation stay inside one escaped log line", func(t *testing.T) {
		logs := secSecretsCaptureLogs(t)
		srv, _ := newSecSecretsServer(t)

		body := fmt.Sprintf(`{"name":%q,"slug":%q,"endpoint_url":%q}`, forged, forged, "https://example.com/"+forged)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs", body, secSweepOwner))

		for line := range strings.SplitSeq(strings.TrimRight(logs.String(), "\n"), "\n") {
			if line == "" {
				continue
			}
			var entry map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &entry), "every log line is one JSON object: %q", line)
			assert.NotEqual(t, marker, entry["msg"])
		}
	})
}
