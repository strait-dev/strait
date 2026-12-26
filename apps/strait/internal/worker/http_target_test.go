package worker

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

const targetTestJWTKey = "target-test-jwt-signing-key-0123456789"

// newTargetExecutor returns an executor that can call dispatchToEndpoint and
// build headers, with a run token key set so every call carries a token.
func newTargetExecutor(t *testing.T, store *mockExecutorStore, client *http.Client) *Executor {
	t.Helper()
	if store == nil {
		store = &mockExecutorStore{}
	}
	pool := NewPool(2)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
	exec := NewExecutor(ExecutorConfig{
		Pool:              pool,
		Queue:             &mockExecQueue{},
		Store:             store,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        client,
		JWTSigningKey:     targetTestJWTKey,
		SecretDecryptor:   fakeEndpointSecretDecryptor{},
	})
	t.Cleanup(exec.CloseCache)
	return exec
}

func verifyDispatchSignature(secret, timestamp, runID string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "." + runID + "." + string(body)))
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

func TestDISP004_InvalidUTF8Body(t *testing.T) {
	t.Parallel()

	cases := map[string][]byte{
		"plain text":                []byte("ok\xff\xfe done"),
		"json-looking with bad utf": []byte("{\"a\":\"\xff\"}"),
		"truncated multibyte":       []byte("caf\xc3"),
	}
	for name, body := range cases {
		t.Run("DISP-004 "+name+" becomes a JSON string with U+FFFD, never half-parsed JSON", func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(body)
			}))
			t.Cleanup(srv.Close)

			e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
			result, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
			require.NoError(t, err)

			require.True(t, json.Valid(result))
			var got string
			require.NoError(t, json.Unmarshal(result, &got), "the result is a JSON string, not an object")
			assert.True(t, strings.ContainsRune(got, '�'), "each invalid byte is replaced by U+FFFD")
			assert.NotContains(t, string(result), "\xff", "the stored bytes are valid UTF-8")
		})
	}

	t.Run("DISP-004 a valid UTF-8 JSON body is kept as is", func(t *testing.T) {
		t.Parallel()
		out := dispatch.NormalizeResult([]byte(`{"name":"Zoë","ok":true}`))
		assert.JSONEq(t, `{"name":"Zoë","ok":true}`, string(out))
	})
}

func TestDISP005_PayloadBytesAreSentAsGiven(t *testing.T) {
	t.Parallel()

	large := `{"blob":"` + strings.Repeat("é你", 800_000) + `"}`
	payloads := map[string]string{
		"large unicode":    large,
		"nested":           `{"a":{"b":{"c":[1,2,{"d":null}]}}}`,
		"odd whitespace":   "  {\n\t\"b\" : 1 ,\r\n \"a\":2 }\n\n",
		"key order":        `{"z":1,"a":2,"m":3}`,
		"escapes":          `{"s":"é\n\"quoted\"\\ 😀"}`,
		"not json at all":  "\x00\x01plain",
		"trailing newline": "{}\n",
	}
	for name, payload := range payloads {
		t.Run("DISP-005 "+name+" arrives byte-identical with a matching Content-Length", func(t *testing.T) {
			t.Parallel()
			var got []byte
			var contentLength int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got, _ = io.ReadAll(r.Body)
				contentLength = r.ContentLength
				assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)

			e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
			run := &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1, Payload: json.RawMessage(payload)}
			_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)
			require.NoError(t, err)

			assert.True(t, bytes.Equal([]byte(payload), got), "the server saw different bytes than were queued")
			assert.Equal(t, int64(len(payload)), contentLength)
		})
	}
}

func TestDISP006_RunJobAndAttemptTravelOnEveryCall(t *testing.T) {
	t.Parallel()

	for _, attempt := range []int{1, 2, 3, 7} {
		t.Run(fmt.Sprintf("DISP-006 attempt %d carries run id, job id, and its own attempt number", attempt), func(t *testing.T) {
			t.Parallel()
			var gotRun, gotJob, gotAttempt string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotRun = r.Header.Get("X-Run-Id")
				gotJob = r.Header.Get("X-Job-Id")
				gotAttempt = r.Header.Get("X-Attempt")
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)

			e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
			run := &domain.JobRun{ProjectID: testProjectID, ID: "run-abc", JobID: "job-xyz", Attempt: attempt}
			_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)
			require.NoError(t, err)

			assert.Equal(t, "run-abc", gotRun)
			assert.Equal(t, "job-xyz", gotJob)
			assert.Equal(t, strconv.Itoa(attempt), gotAttempt)
		})
	}
}

// redirectFixture is a target that answers every request with a redirect, and a
// second server that must never be reached.
type redirectFixture struct {
	target   *httptest.Server
	followed *atomic.Int32
}

func newRedirectFixture(t *testing.T, code int, tlsTarget bool, locationScheme string) redirectFixture {
	t.Helper()
	var followed atomic.Int32
	hidden := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		followed.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(hidden.Close)

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", locationScheme+"://"+hidden.Listener.Addr().String()+"/secret?token=abc")
		w.WriteHeader(code)
		_, _ = w.Write([]byte("moved"))
	})
	var target *httptest.Server
	if tlsTarget {
		target = httptest.NewTLSServer(handler)
	} else {
		target = httptest.NewServer(handler)
	}
	t.Cleanup(target.Close)
	return redirectFixture{target: target, followed: &followed}
}

func TestDISP059_060_RedirectsAreNeverFollowed(t *testing.T) {
	t.Parallel()

	codes := []int{
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect,
	}
	for _, code := range codes {
		t.Run(fmt.Sprintf("DISP-060 %d is an answer, not a path to a second host", code), func(t *testing.T) {
			t.Parallel()
			fx := newRedirectFixture(t, code, false, "http")
			client := resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})
			e := &Executor{httpClient: client, logger: noopLogger()}

			_, err := e.dispatchToEndpoint(context.Background(), fx.target.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1, Payload: json.RawMessage(`{}`)}, nil)

			var endpointErr *domain.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			assert.Equal(t, code, endpointErr.StatusCode)
			assert.Zero(t, fx.followed.Load(), "the redirect target must receive no request")
			assert.NotContains(t, err.Error(), "secret", "the Location is not logged")
			assert.NotContains(t, err.Error(), "token=abc")
			assert.Equal(t, domain.FailureReasonNonRetryable, runFailureReason(err), "every 3xx is a rejection that is not retried")
			assert.True(t, runFailureReason(err).NeverRetry())
		})
	}

	t.Run("DISP-059 a public target that redirects to a private address does not reach it", func(t *testing.T) {
		t.Parallel()
		// Default guard on: the redirect target is loopback, and it must not be
		// dialed even though the guard would also refuse it.
		fx := newRedirectFixture(t, http.StatusFound, false, "http")
		var hits atomic.Int32
		relay := &Executor{
			logger: noopLogger(),
			httpClient: func() *http.Client {
				c := resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})
				mustBaseTransport(t, c).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
					hits.Add(1)
					return (&net.Dialer{}).DialContext(ctx, network, fx.target.Listener.Addr().String())
				}
				return c
			}(),
		}
		_, err := relay.dispatchToEndpoint(context.Background(), "http://public.example.com/hook", &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		var endpointErr *domain.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		assert.Equal(t, http.StatusFound, endpointErr.StatusCode)
		assert.EqualValues(t, 1, hits.Load(), "exactly one connection, to the target, none for the Location")
		assert.Zero(t, fx.followed.Load())
	})

	t.Run("DISP-060 an https target redirecting to http is not followed", func(t *testing.T) {
		t.Parallel()
		fx := newRedirectFixture(t, http.StatusMovedPermanently, true, "http")
		client := resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})
		mustBaseTransport(t, client).TLSClientConfig.RootCAs = poolFor(fx.target)
		e := &Executor{httpClient: client, logger: noopLogger()}

		_, err := e.dispatchToEndpoint(context.Background(), fx.target.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		var endpointErr *domain.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		assert.Equal(t, http.StatusMovedPermanently, endpointErr.StatusCode)
		assert.Zero(t, fx.followed.Load())
	})
}

func TestDISP062_064_SignedCallHeaders(t *testing.T) {
	t.Parallel()

	const secret = "endpoint-signing-secret-for-test"
	type seen struct {
		timestamp string
		runID     string
		signature []string
		body      []byte
	}
	payloads := map[string]string{
		"compact":     `{"a":1}`,
		"whitespace":  "  {\n  \"a\" :   1 }\n",
		"key order":   `{"z":1,"a":2}`,
		"unicode":     `{"n":"Zoë ✓ 你好"}`,
		"empty":       ``,
		"large":       `{"x":"` + strings.Repeat("y", 200_000) + `"}`,
		"escaped":     `{"s":"é \\ \"q\""}`,
		"binary-ish":  "\x00\x01\x02{}",
		"crlf inside": "{\r\n}",
	}
	for name, payload := range payloads {
		t.Run("DISP-064 "+name+": an independent verifier accepts the signature over the received bytes", func(t *testing.T) {
			t.Parallel()
			var got seen
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got.timestamp = r.Header.Get("X-Strait-Timestamp")
				got.runID = r.Header.Get("X-Run-Id")
				got.signature = r.Header.Values("X-Strait-Signature")
				got.body, _ = io.ReadAll(r.Body)
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)

			exec := newTargetExecutor(t, nil, srv.Client())
			job := testJob(srv.URL, 1, 5)
			job.EndpointSigningSecret = secret
			run := testRun(1)
			run.Payload = json.RawMessage(payload)

			require.NoError(t, exec.dispatch(context.Background(), job, run))

			require.Len(t, got.signature, 1, "the signature header is single-valued")
			assert.Equal(t, verifyDispatchSignature(secret, got.timestamp, run.ID, got.body), got.signature[0])
			assert.Equal(t, run.ID, got.runID, "the signed run ID is the one sent in X-Run-ID")
			assert.Equal(t, payload, string(got.body))
			ts, err := strconv.ParseInt(got.timestamp, 10, 64)
			require.NoError(t, err, "the timestamp is unix seconds")
			assert.InDelta(t, time.Now().Unix(), ts, 5)
			assert.True(t, strings.HasPrefix(got.signature[0], "v1="))
		})
	}

	t.Run("DISP-066 a job with no signing secret is refused before anything is sent", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)

		exec := newTargetExecutor(t, nil, srv.Client())
		job := testJob(srv.URL, 1, 5)
		job.EndpointSigningSecret = ""

		err := exec.dispatch(context.Background(), job, testRun(1))

		require.ErrorIs(t, err, dispatch.ErrNoSigningSecret)
		assert.Zero(t, hits.Load(), "an unsigned call must never leave")
	})
}

func TestDISP069_UnopenableSigningSecret(t *testing.T) {
	t.Parallel()

	sealed := "enc:v1:" + "c2VhbGVkLXNpZ25pbmctbWF0ZXJpYWw=" // base64 of "sealed-signing-material"

	t.Run("DISP-069 a decrypt failure sends no request and fails the run as a system error", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
		}))
		t.Cleanup(srv.Close)

		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) {
			job := testJob(srv.URL, 3, 5)
			job.EndpointSigningSecret = sealed
			return job, nil
		}
		pool := NewPool(1)
		t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
		exec := NewExecutor(ExecutorConfig{
			Pool:              pool,
			Queue:             &mockExecQueue{},
			Store:             store,
			PollInterval:      time.Millisecond,
			HeartbeatInterval: time.Hour,
			HTTPClient:        srv.Client(),
			JWTSigningKey:     targetTestJWTKey,
			SecretDecryptor:   failingDecryptor{},
		})
		t.Cleanup(exec.CloseCache)

		exec.execute(context.Background(), testRun(1))

		assert.Zero(t, hits.Load(), "no request may leave when the secret does not open")
		var systemFailed bool
		for _, call := range store.statusUpdates() {
			if call.to == domain.RunStateDeadLetter {
				systemFailed = true
				assert.NotContains(t, fmt.Sprint(call.fields), "sealed-signing-material")
			}
		}
		assert.True(t, systemFailed, "the run ends as a system failure")
		assert.Empty(t, store.scheduleRetries(), "a secret that cannot open is not retried")
		assert.Empty(t, store.healthResults(), "an unopenable secret says nothing about the endpoint")
	})

	t.Run("DISP-069 the error names the failure and holds neither the secret nor its ciphertext", func(t *testing.T) {
		t.Parallel()
		exec := &Executor{secretDecryptor: failingDecryptor{}, jwtSigningKey: targetTestJWTKey}
		job := testJob("https://example.com/hook", 1, 5)
		job.EndpointSigningSecret = sealed

		_, err := sentCallHeaders(exec, job, testRun(1))

		require.Error(t, err)
		var setupErr *dispatch.SetupError
		require.ErrorAs(t, err, &setupErr)
		assert.True(t, setupErr.Permanent)
		assert.Contains(t, err.Error(), "decrypt endpoint signing secret")
		assert.NotContains(t, err.Error(), "c2VhbGVk")
		assert.NotContains(t, err.Error(), "sealed-signing-material")
	})
}

type failingDecryptor struct{}

func (failingDecryptor) Decrypt([]byte) ([]byte, error) {
	return nil, errors.New("kms: key unavailable")
}

func TestDISP071_RunTokenExpiry(t *testing.T) {
	t.Parallel()

	parse := func(t *testing.T, token string, at time.Time) (*jwt.RegisteredClaims, error) {
		t.Helper()
		claims := &jwt.RegisteredClaims{}
		_, err := jwt.ParseWithClaims(token, claims, func(*jwt.Token) (any, error) {
			return []byte(targetTestJWTKey), nil
		}, jwt.WithTimeFunc(func() time.Time { return at }), jwt.WithIssuedAt())
		return claims, err
	}

	t.Run("DISP-071 the token expires with the run: valid just before, rejected just after", func(t *testing.T) {
		t.Parallel()
		exec := &Executor{jwtSigningKey: targetTestJWTKey}
		runEnds := time.Now().Add(90 * time.Second).Truncate(time.Second)
		run := testRun(2)
		run.ExpiresAt = &runEnds

		headers, err := sentCallHeaders(exec, testJob("https://example.com", 3, 30), run)
		require.NoError(t, err)
		token := headers.Get("X-Run-Token")
		require.NotEmpty(t, token)

		claims, err := parse(t, token, runEnds.Add(-time.Second))
		require.NoError(t, err, "valid until the run ends")
		assert.Equal(t, run.ID, claims.Subject)
		assert.Equal(t, runEnds.Unix(), claims.ExpiresAt.Unix(), "the token ends with the run, not a tick longer")

		_, err = parse(t, token, runEnds.Add(time.Second))
		require.ErrorIs(t, err, jwt.ErrTokenExpired, "rejected after the run ends")
	})

	t.Run("DISP-071 a retry after the start deadline gets a token that is still valid", func(t *testing.T) {
		t.Parallel()
		exec := &Executor{jwtSigningKey: targetTestJWTKey}
		started := time.Now().Add(-time.Minute)
		run := testRun(2)
		run.ExpiresAt = &started
		before := time.Now()

		headers, err := sentCallHeaders(exec, testJob("https://example.com", 3, 30), run)
		require.NoError(t, err)

		claims, err := parse(t, headers.Get("X-Run-Token"), time.Now())
		require.NoError(t, err)
		assert.InDelta(t, before.Add(90*time.Second).Unix(), claims.ExpiresAt.Unix(), 2)
	})

	t.Run("DISP-071 a run with no expiry gets the job timeout plus 60 seconds", func(t *testing.T) {
		t.Parallel()
		exec := &Executor{jwtSigningKey: targetTestJWTKey}
		before := time.Now()
		headers, err := sentCallHeaders(exec, testJob("https://example.com", 3, 30), testRun(1))
		require.NoError(t, err)

		claims, err := parse(t, headers.Get("X-Run-Token"), time.Now())
		require.NoError(t, err)
		want := before.Add(90 * time.Second)
		assert.InDelta(t, want.Unix(), claims.ExpiresAt.Unix(), 2)
	})
}

func TestDISP072_RunTokenIsAlwaysSent(t *testing.T) {
	t.Parallel()

	t.Run("DISP-072 every call carries a token when the key is set", func(t *testing.T) {
		t.Parallel()
		var token string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token = r.Header.Get("X-Run-Token")
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)

		exec := newTargetExecutor(t, nil, srv.Client())
		require.NoError(t, exec.dispatch(context.Background(), testJob(srv.URL, 1, 5), testRun(1)))
		assert.NotEmpty(t, token)
	})

	t.Run("DISP-072 no call leaves when there is no key to sign a token with", func(t *testing.T) {
		t.Parallel()
		headers, err := sentCallHeaders(&Executor{}, testJob("https://example.com", 3, 30), testRun(1))

		require.ErrorIs(t, err, dispatch.ErrNoRunTokenKey)
		var setupErr *dispatch.SetupError
		require.ErrorAs(t, err, &setupErr)
		assert.True(t, setupErr.Permanent)
		assert.Nil(t, headers, "nothing may be sent without a run token")
	})
}

func TestDISP076_HeaderInjectionIsRefused(t *testing.T) {
	t.Parallel()

	cases := map[string]map[string]string{
		"CRLF in a value":     {"X-Secret-TOKEN": "abc\r\nX-Injected: yes"},
		"LF in a value":       {"X-Secret-TOKEN": "abc\nX-Injected: yes"},
		"NUL in a value":      {"X-Secret-TOKEN": "abc\x00def"},
		"CRLF in a name":      {"X-Secret-A\r\nX-Injected": "v"},
		"space in a name":     {"X-Secret-A B": "v"},
		"colon in a name":     {"X-Secret-A:B": "v"},
		"non-token name byte": {"X-Secret-é": "v"},
	}
	for name, extra := range cases {
		t.Run("DISP-076 "+name+": no request is sent and the error says only that a header is invalid", func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				assert.Empty(t, r.Header.Values("X-Injected"))
			}))
			t.Cleanup(srv.Close)

			e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
			_, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, extra)

			require.Error(t, err)
			assert.Zero(t, hits.Load())
			assert.Contains(t, err.Error(), "invalid header")
			assert.NotContains(t, err.Error(), "abc")
			assert.NotContains(t, err.Error(), "Injected")
		})
	}
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDISP083_StraitHeadersCannotBeOverridden(t *testing.T) {
	t.Parallel()

	const secret = "endpoint-signing-secret-for-test"
	var headers http.Header
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers = r.Header.Clone()
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	store := &mockExecutorStore{}
	store.listSecretsFn = func(context.Context, string, string) ([]domain.JobSecret, error) {
		// Secret names chosen to look like Strait headers.
		return []domain.JobSecret{
			{SecretKey: "Strait-Signature", Value: domain.NewSecretValue([]byte("forged"))},
			{SecretKey: "Strait-Timestamp", Value: domain.NewSecretValue([]byte("0"))},
			{SecretKey: "Run-Token", Value: domain.NewSecretValue([]byte("forged"))},
			{SecretKey: "Run-ID", Value: domain.NewSecretValue([]byte("forged-run"))},
		}, nil
	}
	exec := newTargetExecutor(t, store, srv.Client())
	job := testJob(srv.URL, 1, 5)
	job.EndpointSigningSecret = secret
	run := testRun(1)

	require.NoError(t, exec.dispatch(context.Background(), job, run))

	t.Run("DISP-083 a job secret named like a Strait header cannot replace it", func(t *testing.T) {
		require.Len(t, headers.Values("X-Strait-Signature"), 1)
		assert.Equal(t, verifyDispatchSignature(secret, headers.Get("X-Strait-Timestamp"), run.ID, body), headers.Get("X-Strait-Signature"))
		assert.NotEqual(t, "0", headers.Get("X-Strait-Timestamp"))
		assert.Equal(t, run.ID, headers.Get("X-Run-Id"))
		assert.NotEqual(t, "forged", headers.Get("X-Run-Token"))
		assert.Equal(t, "forged", headers.Get("X-Secret-Strait-Signature"), "the secret is still delivered under its own prefix")
	})

	t.Run("DISP-083 headers Strait owns win over any extra header with the same name", func(t *testing.T) {
		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, map[string]string{
			"X-Run-ID":     "forged",
			"X-Job-ID":     "forged",
			"X-Attempt":    "99",
			"Content-Type": "text/plain",
		})
		require.NoError(t, err)
		assert.Equal(t, run.ID, headers.Get("X-Run-Id"))
		assert.Equal(t, run.JobID, headers.Get("X-Job-Id"))
		assert.Equal(t, "1", headers.Get("X-Attempt"))
		assert.Equal(t, "application/json", headers.Get("Content-Type"))
	})
}

func TestDISP084_085_AttemptTimeoutBoundary(t *testing.T) {
	t.Parallel()

	const timeout = 400 * time.Millisecond
	respondAfter := func(delay time.Duration) (*httptest.Server, *atomic.Bool) {
		var delivered atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(delay):
				delivered.Store(true)
				_, _ = w.Write([]byte(`{"late":false}`))
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(srv.Close)
		return srv, &delivered
	}

	t.Run("DISP-084 a response just inside the timeout is returned", func(t *testing.T) {
		t.Parallel()
		srv, _ := respondAfter(timeout - 150*time.Millisecond)
		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		result, err := e.dispatchToEndpoint(ctx, srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		require.NoError(t, err)
		assert.JSONEq(t, `{"late":false}`, string(result))
	})

	t.Run("DISP-085 a response just outside the timeout is a timeout, the socket closes, and a late 200 is not delivered", func(t *testing.T) {
		t.Parallel()
		var closed atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(timeout + 150*time.Millisecond):
				_, _ = w.Write([]byte(`{"late":true}`))
			case <-r.Context().Done():
				closed.Store(true)
			}
		}))
		t.Cleanup(srv.Close)

		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		result, err := e.dispatchToEndpoint(ctx, srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		require.Error(t, err)
		assert.Nil(t, result, "a late 200 is not delivered")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, domain.FailureReasonJobError, runFailureReason(err))
		require.Eventually(t, closed.Load, 2*time.Second, 10*time.Millisecond, "the server must see the connection closed")
	})
}

func TestDISP086_TimeoutPhases(t *testing.T) {
	t.Parallel()

	const timeout = 250 * time.Millisecond

	run := func(t *testing.T, client *http.Client, url string) error {
		t.Helper()
		e := &Executor{httpClient: client, logger: noopLogger()}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := e.dispatchToEndpoint(ctx, url, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		return err
	}

	t.Run("DISP-086 a blackholed connect times out as CallTimedOut (DISP-Q4)", func(t *testing.T) {
		t.Parallel()
		client := &http.Client{Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				<-ctx.Done() // a SYN that is never answered
				return nil, ctx.Err()
			},
		}}
		err := run(t, client, "http://203.0.113.1:81/")
		require.Error(t, err)
		assert.Equal(t, domain.FailureReasonJobError, runFailureReason(err))
	})

	t.Run("DISP-086 a server that never sends headers times out", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
		t.Cleanup(srv.Close)
		err := run(t, srv.Client(), srv.URL)
		require.Error(t, err)
		assert.Equal(t, domain.FailureReasonJobError, runFailureReason(err))
	})

	t.Run("DISP-086 a slow trickle of body bytes times out while streaming", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			for {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(30 * time.Millisecond):
					_, _ = w.Write([]byte("x"))
					flusher.Flush()
				}
			}
		}))
		t.Cleanup(srv.Close)
		err := run(t, srv.Client(), srv.URL)
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, domain.FailureReasonJobError, runFailureReason(err))
	})
}

func TestDISP087_AttemptTimeoutOrder(t *testing.T) {
	t.Parallel()

	t.Run("DISP-087 the job timeout applies when no override is set", func(t *testing.T) {
		t.Parallel()
		exec := &Executor{logger: noopLogger()}
		policy := defaultExecutionPolicy(testJob("https://example.com", 3, 45))
		assert.Equal(t, 45*time.Second, exec.dispatchTimeout(testJob("https://example.com", 3, 45), policy, nil))
	})

	t.Run("DISP-087 a step override replaces the job timeout, and a zero override does not", func(t *testing.T) {
		t.Parallel()
		for override, want := range map[int]int{90: 90, 0: 30} {
			ms := &mockExecutorStore{
				getPipelineStepRunFn: func(context.Context, string) (*domain.PipelineStepRun, error) {
					return &domain.PipelineStepRun{ID: "wsr", PipelineRunID: "wr", StepRef: "a"}, nil
				},
				getPipelineRunFn: func(context.Context, string) (*domain.PipelineRun, error) {
					return &domain.PipelineRun{ID: "wr", PipelineID: "wf", PipelineVersion: 1}, nil
				},
				listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
					return []domain.PipelineStep{{StepRef: "a", TimeoutSecsOverride: override}}, nil
				},
			}
			exec := &Executor{store: ms, logger: noopLogger()}
			job := testJob("https://example.com", 3, 30)
			policy, err := exec.resolveExecutionPolicy(context.Background(), &domain.JobRun{ProjectID: testProjectID, ID: "r", PipelineStepRunID: "wsr"}, defaultExecutionPolicy(job))
			require.NoError(t, err)
			assert.Equal(t, time.Duration(want)*time.Second, exec.dispatchTimeout(job, policy, nil), "override %d", override)
		}
	})

	t.Run("DISP-087 a job saved without a timeout gets the default, not an expired context", func(t *testing.T) {
		t.Parallel()
		exec := &Executor{logger: noopLogger()}
		job := testJob("https://example.com", 3, 0)
		assert.Equal(t, defaultExecutorHTTPTimeout, exec.dispatchTimeout(job, defaultExecutionPolicy(job), nil))
	})

	t.Run("DISP-087 the default is for a job without a timeout and does not cut a longer one", func(t *testing.T) {
		t.Parallel()
		const fallback = 50 * time.Millisecond
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(6 * fallback):
				_, _ = w.Write([]byte(`{}`))
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(srv.Close)
		client := resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true, ExecutorHTTPTimeout: fallback})
		e := &Executor{httpClient: client, defaultAttemptTimeout: fallback, logger: noopLogger()}

		unset := testJob(srv.URL, 3, 0)
		assert.Equal(t, fallback, e.dispatchTimeout(unset, defaultExecutionPolicy(unset), nil))

		long := testJob(srv.URL, 3, 3600)
		ctx, cancel := context.WithTimeout(context.Background(), e.dispatchTimeout(long, defaultExecutionPolicy(long), nil))
		defer cancel()
		_, err := e.dispatchToEndpoint(ctx, srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		require.NoError(t, err, "a job that allows an hour is not cut by the default")
	})
}

func TestDISP091_092_093_ResponseBodyLimits(t *testing.T) {
	t.Parallel()

	const readLimit = dispatch.MaxResponseBytes

	t.Run("DISP-091 an endless body with no Content-Length stops at the limit, in bounded memory", func(t *testing.T) {
		t.Parallel()
		var written atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			chunk := bytes.Repeat([]byte("a"), 32*1024)
			for r.Context().Err() == nil {
				n, err := w.Write(chunk)
				written.Add(int64(n))
				if err != nil {
					return
				}
			}
		}))
		t.Cleanup(srv.Close)

		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		started := time.Now()
		result, err := e.dispatchToEndpoint(ctx, srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		require.ErrorIs(t, err, dispatch.ErrResponseTooLarge)
		assert.Empty(t, result, "an oversize answer is never cut and stored")
		assert.Less(t, time.Since(started), 5*time.Second, "reading stops at the limit; it does not wait for the timeout")
	})

	t.Run("DISP-091 a Content-Length smaller than the stream cannot widen the read", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("response writer cannot hijack")
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			defer conn.Close()
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n")
			_, _ = buf.Write(bytes.Repeat([]byte("b"), 4*readLimit))
			_ = buf.Flush()
		}))
		t.Cleanup(srv.Close)

		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		result, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		require.NoError(t, err)
		assert.LessOrEqual(t, len(result), 10+2, "the declared length bounds what is read")
	})

	t.Run("DISP-092 a gzip body that expands past the limit is limited after decompression", func(t *testing.T) {
		t.Parallel()
		var wire int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			var buf bytes.Buffer
			zw := gzip.NewWriter(&buf)
			_, _ = zw.Write(bytes.Repeat([]byte("z"), 64<<20)) // 64 MiB of zeros compresses to about 64 KiB
			_ = zw.Close()
			wire = buf.Len()
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(buf.Bytes())
		}))
		t.Cleanup(srv.Close)

		client := resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})
		e := &Executor{httpClient: client, logger: noopLogger()}
		result, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		require.ErrorIs(t, err, dispatch.ErrResponseTooLarge, "the limit applies to decompressed bytes")
		require.Less(t, wire, dispatch.MaxResponseBytes, "the bomb is small on the wire")
		assert.Empty(t, result)
	})

	t.Run("DISP-093 an error page of several megabytes keeps a capped body and none of it in the message", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write(bytes.Repeat([]byte("SECRET-PAGE "), 600_000))
		}))
		t.Cleanup(srv.Close)

		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)

		var endpointErr *domain.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		assert.Equal(t, http.StatusInternalServerError, endpointErr.StatusCode)
		assert.LessOrEqual(t, len(endpointErr.Body), dispatch.MaxErrorBodyBytes)
		assert.NotContains(t, err.Error(), "SECRET-PAGE", "the body is never part of the error text")
	})
}

func TestDISP094_LargeRequestPayload(t *testing.T) {
	t.Parallel()
	// DISP-Q1: Dispatch sets no payload cap; the trigger limit applies. A large
	// payload passes through whole and does not crash the call.
	var size int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		size = n
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	payload := json.RawMessage(`{"x":"` + strings.Repeat("p", 20<<20) + `"}`)
	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	_, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1, Payload: payload}, nil)

	require.NoError(t, err)
	assert.Equal(t, int64(len(payload)), size, "a 20 MiB payload is sent whole")
}

func TestDISP102_103_104_NetworkFailures(t *testing.T) {
	t.Parallel()

	retried := func(t *testing.T, err error) {
		t.Helper()
		assert.Equal(t, domain.FailureReasonUnreachable, runFailureReason(err), "an unreachable target is recorded as unreachable")
		assert.False(t, runFailureReason(err).NeverRetry(), "and it is retried")
	}

	t.Run("DISP-102 a name that does not exist is unreachable and retried", func(t *testing.T) {
		t.Parallel()
		client := &http.Client{Transport: &http.Transport{
			DialContext: func(_ context.Context, _, address string) (net.Conn, error) {
				host, _, _ := net.SplitHostPort(address)
				return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
			},
		}}
		e := &Executor{httpClient: client, logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), "http://nxdomain.invalid/", &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		require.Error(t, err)
		retried(t, err)
		assert.NotContains(t, err.Error(), "nxdomain.invalid", "the error holds no host")
	})

	t.Run("DISP-102 a typed DNS error is unreachable even when its text is different", func(t *testing.T) {
		t.Parallel()
		retried(t, &net.DNSError{Err: "server misbehaving", Name: "x"})
	})

	t.Run("DISP-103 a connection reset after the headers is unreachable and retried", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj := w.(http.Hijacker)
			conn, buf, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npartial")
			_ = buf.Flush()
			if tcp, ok := conn.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0) // close sends RST, not FIN
			}
			_ = conn.Close()
		}))
		t.Cleanup(srv.Close)
		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		require.Error(t, err)
		retried(t, err)
	})

	t.Run("DISP-103 a connection closed mid-body is unreachable and retried", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj := w.(http.Hijacker)
			conn, buf, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npartial")
			_ = buf.Flush()
			_ = conn.Close() // FIN with 993 bytes missing
		}))
		t.Cleanup(srv.Close)
		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		require.Error(t, err)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		retried(t, err)
	})

	t.Run("DISP-103 a connection closed before any byte is unreachable and retried", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_ = conn.Close()
		}))
		t.Cleanup(srv.Close)
		e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), srv.URL, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		require.Error(t, err)
		retried(t, err)
	})
}

func TestDISP104_TLSFailures(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})

	newClient := func(t *testing.T, srv *httptest.Server, trust bool) *http.Client {
		t.Helper()
		client := resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true})
		if trust {
			mustBaseTransport(t, client).TLSClientConfig.RootCAs = poolFor(srv)
		}
		return client
	}
	requireUnreachable := func(t *testing.T, client *http.Client, url string) {
		t.Helper()
		before := hits.Load()
		e := &Executor{httpClient: client, logger: noopLogger()}
		_, err := e.dispatchToEndpoint(context.Background(), url, &domain.JobRun{ProjectID: testProjectID, ID: "r", JobID: "j", Attempt: 1}, nil)
		require.Error(t, err)
		assert.Equal(t, domain.FailureReasonUnreachable, runFailureReason(err), "a TLS failure means the target is unreachable: %v", err)
		assert.False(t, runFailureReason(err).NeverRetry())
		assert.Equal(t, before, hits.Load(), "no request is made over a failed handshake")
	}

	t.Run("DISP-104 a self-signed certificate is refused", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(handler)
		t.Cleanup(srv.Close)
		requireUnreachable(t, newClient(t, srv, false), srv.URL)
	})

	t.Run("DISP-104 an expired certificate is refused", func(t *testing.T) {
		t.Parallel()
		srv := newTLSServerWithCert(t, handler, certSpec{notBefore: time.Now().Add(-48 * time.Hour), notAfter: time.Now().Add(-time.Hour), ip: net.IPv4(127, 0, 0, 1)})
		requireUnreachable(t, newClient(t, srv, true), srv.URL)
	})

	t.Run("DISP-104 a certificate for another name is refused", func(t *testing.T) {
		t.Parallel()
		srv := newTLSServerWithCert(t, handler, certSpec{notBefore: time.Now().Add(-time.Hour), notAfter: time.Now().Add(time.Hour), dns: "other.example.com"})
		requireUnreachable(t, newClient(t, srv, true), srv.URL)
	})

	t.Run("DISP-104 a server that speaks only below TLS 1.2 is refused", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewUnstartedServer(handler)
		srv.TLS = tlsConfigMaxVersion(0x0302) // TLS 1.1
		srv.StartTLS()
		t.Cleanup(srv.Close)
		requireUnreachable(t, newClient(t, srv, true), srv.URL)
	})

	t.Run("DISP-104 the transport never skips certificate checks", func(t *testing.T) {
		t.Parallel()
		cfg := mustBaseTransport(t, resolveExecutorHTTPClient(ExecutorConfig{})).TLSClientConfig
		assert.False(t, cfg.InsecureSkipVerify)
		assert.GreaterOrEqual(t, int(cfg.MinVersion), 0x0303, "TLS 1.2 is the floor")
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDISP133_134_FallbackCall(t *testing.T) {
	t.Parallel()

	const secret = "endpoint-signing-secret-for-test"
	type call struct {
		path    string
		headers http.Header
		body    []byte
	}
	var mu sync.Mutex
	var calls []call
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, call{path: r.URL.Path, headers: r.Header.Clone(), body: body})
		mu.Unlock()
		if r.URL.Path == "/primary" {
			w.WriteHeader(http.StatusTooManyRequests) // a transient class, so the fallback is used
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	store := &mockExecutorStore{}
	store.listSecretsFn = func(context.Context, string, string) ([]domain.JobSecret, error) {
		return []domain.JobSecret{{SecretKey: "API_KEY", Value: domain.NewSecretValue([]byte("k-123"))}}, nil
	}
	exec := newTargetExecutor(t, store, srv.Client())
	job := testJob(srv.URL+"/primary", 1, 5)
	job.FallbackEndpointURL = srv.URL + "/fallback"
	job.EndpointSigningSecret = secret
	run := testRun(1)

	ctx := withDispatchCache(context.Background())
	_, _, primaryErr := exec.tracedDispatch(ctx, job, run)
	require.Error(t, primaryErr)
	time.Sleep(1100 * time.Millisecond) // a fresh unix-second timestamp for the fallback
	fallbackCall := exec.tryFallbackDispatch(ctx, job, run, primaryErr, 5*time.Second)
	require.NoError(t, fallbackCall.err)
	require.True(t, fallbackCall.succeeded)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, calls, 2)
	primary, fallback := calls[0], calls[1]

	t.Run("DISP-133 the fallback carries the same secrets, run token subject, and run identity", func(t *testing.T) {
		assert.Equal(t, "k-123", fallback.headers.Get("X-Secret-Api_key"))
		assert.Equal(t, primary.headers.Get("X-Secret-Api_key"), fallback.headers.Get("X-Secret-Api_key"))
		for _, h := range []string{"X-Run-ID", "X-Job-ID", "X-Attempt", "Content-Type"} {
			assert.Equal(t, primary.headers.Get(h), fallback.headers.Get(h), h)
		}
		claims := func(token string) *jwt.RegisteredClaims {
			c := &jwt.RegisteredClaims{}
			_, err := jwt.ParseWithClaims(token, c, func(*jwt.Token) (any, error) { return []byte(targetTestJWTKey), nil })
			require.NoError(t, err)
			return c
		}
		assert.Equal(t, claims(primary.headers.Get("X-Run-Token")).Subject, claims(fallback.headers.Get("X-Run-Token")).Subject)
	})

	t.Run("DISP-133 the fallback is signed with its own fresh timestamp over its own bytes", func(t *testing.T) {
		assert.NotEmpty(t, fallback.headers.Get("X-Strait-Signature"))
		assert.Equal(t, verifyDispatchSignature(secret, fallback.headers.Get("X-Strait-Timestamp"), fallback.headers.Get("X-Run-Id"), fallback.body), fallback.headers.Get("X-Strait-Signature"))
		assert.Equal(t, verifyDispatchSignature(secret, primary.headers.Get("X-Strait-Timestamp"), primary.headers.Get("X-Run-Id"), primary.body), primary.headers.Get("X-Strait-Signature"))
		assert.NotEqual(t, primary.headers.Get("X-Strait-Timestamp"), fallback.headers.Get("X-Strait-Timestamp"))
	})

	t.Run("DISP-134 when both calls fail the error reports both and the run follows the retry policy", func(t *testing.T) {
		both := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/primary" {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(both.Close)

		st := &mockExecutorStore{}
		st.getJobFn = func(context.Context, string) (*domain.Job, error) {
			j := testJob(both.URL+"/primary", 3, 5)
			j.FallbackEndpointURL = both.URL + "/fallback"
			return j, nil
		}
		ex := newTargetExecutor(t, st, both.Client())
		ex.execute(context.Background(), testRun(1))

		var msg string
		for _, c := range st.statusUpdates() {
			if e, ok := c.fields["error"].(string); ok {
				msg = e
			}
		}
		assert.Contains(t, msg, "primary dispatch failed")
		assert.Contains(t, msg, "429")
		assert.Contains(t, msg, "fallback dispatch failed")
		assert.Contains(t, msg, "503")
		assert.NotEmpty(t, st.scheduleRetries(), "the run follows the retry policy: a retry is scheduled")
	})
}

func TestDISP135_FallbackGoesThroughTheSameGuard(t *testing.T) {
	t.Parallel()

	t.Run("DISP-135 a private fallback URL is blocked and the primary error is still reported", func(t *testing.T) {
		t.Parallel()
		exec := newTargetExecutor(t, nil, resolveExecutorHTTPClient(ExecutorConfig{}))
		job := testJob("https://primary.example.com/hook", 1, 5)
		job.FallbackEndpointURL = "http://169.254.169.254/latest/meta-data/"
		primaryErr := &domain.EndpointError{StatusCode: http.StatusTooManyRequests}

		fallbackCall := exec.tryFallbackDispatch(context.Background(), job, testRun(1), primaryErr, 5*time.Second)
		err := fallbackCall.err

		require.Error(t, err)
		assert.False(t, fallbackCall.succeeded)
		assert.Contains(t, err.Error(), "ssrf: blocked private dial address")
		assert.Contains(t, err.Error(), "endpoint returned 429", "the primary result is not hidden")
		assert.NotContains(t, err.Error(), "169.254.169.254", "the address is not echoed")
	})

	t.Run("DISP-135 a fallback that redirects is not followed", func(t *testing.T) {
		t.Parallel()
		fx := newRedirectFixture(t, http.StatusFound, false, "http")
		exec := newTargetExecutor(t, nil, resolveExecutorHTTPClient(ExecutorConfig{AllowPrivateEndpoints: true}))
		job := testJob("https://primary.example.com/hook", 1, 5)
		job.FallbackEndpointURL = fx.target.URL

		fallbackCall := exec.tryFallbackDispatch(context.Background(), job, testRun(1), &domain.EndpointError{StatusCode: http.StatusTooManyRequests}, 5*time.Second)

		require.Error(t, fallbackCall.err)
		assert.False(t, fallbackCall.succeeded)
		assert.Zero(t, fx.followed.Load())
	})
}
