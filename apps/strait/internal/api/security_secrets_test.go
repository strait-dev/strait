package api

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"

	"strait/internal/config"
	straitcrypto "strait/internal/crypto"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secSecretsFieldName matches the names of stored fields that hold a secret.
var secSecretsFieldName = regexp.MustCompile(`(?i)(secret|password|token|encrypted|hash|signingkey|credential|authconfig|privatekey)`)

// secSecretsSyncBuffer is a log sink safe for the concurrent handlers.
type secSecretsSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *secSecretsSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *secSecretsSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// secSecretsCaptureLogs routes the default logger into a buffer for the test.
func secSecretsCaptureLogs(t *testing.T) *secSecretsSyncBuffer {
	t.Helper()
	sink := &secSecretsSyncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return sink
}

// secSecretsNotSecret lists fields the name match picks up that hold no
// secret: the audit chain link is a digest of the previous entry, and a
// secret key is the name of a secret, not its value.
var secSecretsNotSecret = map[string]string{
	"PreviousHash": "digest linking audit entries",
	"SecretKey":    "name of a stored secret",
}

// secSecretsStoredFields returns the names of every secret-bearing field on
// the rows the store returns, found by walking the store interface's result
// types. A field is secret when JSON hides it or its name says so.
func secSecretsStoredFields(t *testing.T) []string {
	t.Helper()
	seen := map[reflect.Type]bool{}
	found := map[string]bool{}
	var walk func(rt reflect.Type)
	walk = func(rt reflect.Type) {
		for rt.Kind() == reflect.Pointer || rt.Kind() == reflect.Slice || rt.Kind() == reflect.Array || rt.Kind() == reflect.Map {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct || seen[rt] || rt.PkgPath() == "time" {
			return
		}
		seen[rt] = true
		for i := range rt.NumField() {
			f := rt.Field(i)
			hidden := f.Tag.Get("json") == "-"
			bytesOrString := f.Type.Kind() == reflect.String || f.Type == reflect.TypeFor[[]byte]() || f.Type == reflect.TypeFor[map[string]string]()
			if _, benign := secSecretsNotSecret[f.Name]; bytesOrString && !benign && (hidden || secSecretsFieldName.MatchString(f.Name)) {
				found[f.Name] = true
			}
			walk(f.Type)
		}
	}
	mt := reflect.TypeFor[APIStoreMock]()
	for i := range mt.NumField() {
		f := mt.Field(i)
		if f.Type.Kind() != reflect.Func {
			continue
		}
		for j := range f.Type.NumOut() {
			walk(f.Type.Out(j))
		}
	}
	var out []string
	for name := range found {
		out = append(out, name)
	}
	return out
}

// secSecretsLeaks returns the secret canaries found in text: a stored secret
// field the store returned, or a secret the client submitted.
func secSecretsLeaks(text string, fields []string) []string {
	var leaks []string
	for _, name := range fields {
		if regexp.MustCompile(regexp.QuoteMeta(secSweepCanary+"-"+name) + `\b`).MatchString(text) {
			leaks = append(leaks, secSweepCanary+"-"+name)
		}
	}
	for _, m := range regexp.MustCompile(regexp.QuoteMeta(secSweepRequestSecret)+`[-\w]*`).FindAllString(text, -1) {
		leaks = append(leaks, m)
	}
	return leaks
}

// secSecretsSealedInStore names the store writes that receive a submitted
// secret in plaintext because the store seals it before the SQL statement.
// Each is proved at the store layer.
var secSecretsSealedInStore = map[string]string{
	"CreateLogDrain":            "store/log_drains.go seals auth_config (log_drains_sealing_test.go)",
	"UpdateLogDrain":            "store/log_drains.go seals auth_config (log_drains_sealing_test.go)",
	"CreateNotificationChannel": "store/notification_channels.go encrypts config",
	"UpdateNotificationChannel": "store/notification_channels.go encrypts config",
}

// secSecretsStream reports whether a route is a long-lived event stream,
// which the stream sweep (SEC-008) covers.
func secSecretsStream(route string) bool { return strings.Contains(route, "stream") }

// secSecretsGeneratedOnce names the responses that return a secret the server just
// generated, once, to its creator. They never carry a stored or submitted one.
var secSecretsGeneratedOnce = map[string]string{}

func newSecSecretsServer(t *testing.T) (*Server, *secSweepStore) {
	t.Helper()
	st := newSecSweepStore()
	key := strings.Repeat("k", 32)
	enc, err := straitcrypto.NewEncryptor(key)
	require.NoError(t, err)
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
		SecretEncryptionKey: key,
	}
	srv := NewServer(ServerDeps{
		Config:         cfg,
		Store:          st.APIStoreMock,
		Queue:          &mockQueue{},
		PubSub:         &mockPublisher{},
		Encryptor:      enc,
		WorkflowEngine: secSweepEngine{t: t},
	})
	t.Cleanup(srv.Close)
	return srv, st
}

// TestSecuritySecretsSweep replays every route as the project that owns the
// data, with secret-bearing fields filled in the store rows and in every
// request body, and scans what comes back, what is logged, and what is
// written for a secret.
func TestSecuritySecretsSweep(t *testing.T) {
	fields := secSecretsStoredFields(t)
	require.GreaterOrEqual(t, len(fields), 8, "the store walk must find the secret fields: %v", fields)

	logs := secSecretsCaptureLogs(t)
	srv, st := newSecSecretsServer(t)
	bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
	bodies.secretFields = true
	bodies.projectValue = secSweepOwner

	type observed struct {
		name   string
		code   int
		body   string
		writes []secSweepCall
	}
	var all []observed
	for _, rt := range secSweepRoutes(t, srv) {
		if secSecretsStream(rt.Route) {
			continue
		}
		res := secSweepRun(t, srv, st, bodies, rt, secSweepOwner)
		all = append(all, observed{name: secSweepName(rt), code: res.code, body: res.body, writes: res.writes})
	}
	require.Greater(t, len(all), 100, "the sweep must reach the route table")

	t.Run("SEC-031 no response returns a stored or submitted secret", func(t *testing.T) {
		reached := 0
		for _, o := range all {
			if o.code < 300 {
				reached++
			}
			if reason, ok := secSecretsGeneratedOnce[o.name]; ok {
				t.Logf("skipped %s: %s", o.name, reason)
				continue
			}
			assert.Empty(t, secSecretsLeaks(o.body, fields), "%s returned a secret: %s", o.name, o.body)
		}
		assert.Greater(t, reached, 40, "the sweep must reach handlers that answer successfully")
	})

	t.Run("SEC-032 no log line holds a stored or submitted secret", func(t *testing.T) {
		assert.Empty(t, secSecretsLeaks(logs.String(), fields))
		assert.NotEmpty(t, logs.String(), "the sweep must produce log lines to scan")
	})

	t.Run("SEC-034 audit entries hold no secret", func(t *testing.T) {
		audits := 0
		for _, o := range all {
			for _, w := range o.writes {
				if w.Method != "CreateAuditEvent" {
					continue
				}
				audits++
				assert.Empty(t, secSecretsLeaks(w.Dump, fields), "%s wrote an audit event with a secret: %s", o.name, w.Dump)
			}
		}
		assert.Positive(t, audits, "the sweep must reach audit writes")
	})

	t.Run("SEC-044 no write persists a submitted secret in plaintext", func(t *testing.T) {
		writes := 0
		for _, o := range all {
			for _, w := range o.writes {
				if reason, ok := secSecretsSealedInStore[w.Method]; ok {
					t.Logf("skipped %s %s: %s", o.name, w.Method, reason)
					continue
				}
				writes++
				var leaked []string
				for _, m := range regexp.MustCompile(regexp.QuoteMeta(secSweepRequestSecret)+`[-\w]*`).FindAllString(w.Dump, -1) {
					leaked = append(leaked, m)
				}
				assert.Empty(t, leaked, "%s: %s stored a submitted secret in plaintext", o.name, w.Method)
			}
		}
		assert.Greater(t, writes, 30, "the sweep must reach store writes")
	})
}

// TestSecurityErrorBodies forces the store to fail and to panic on every
// route and checks that no response carries the error text, a stack, or a
// secret.
func TestSecurityErrorBodies(t *testing.T) {
	const canary = "CANARY-ERR-password=hunter2-host=db.internal.example"
	internals := []string{canary, "goroutine ", "runtime/debug", ".go:", "pgx", "panic"}

	run := func(t *testing.T, setup func(st *secSweepStore)) (checked, failures int) {
		srv, st := newSecSweepServer(t)
		setup(st)
		bodies := newSecSweepBodies(t, srv.cachedOpenAPISpec)
		bodies.projectValue = secSweepOwner
		for _, rt := range secSweepRoutes(t, srv) {
			if secSecretsStream(rt.Route) {
				continue
			}
			res := secSweepRun(t, srv, st, bodies, rt, secSweepOwner)
			if res.code < 500 {
				continue
			}
			failures++
			for _, marker := range internals {
				assert.NotContains(t, res.body, marker, "%s answered %d with an internal detail", secSweepName(rt), res.code)
			}
		}
		return len(srv.cachedOpenAPISpec), failures
	}

	t.Run("SEC-043 a store error is not echoed in a 500 response", func(t *testing.T) {
		_, failures := run(t, func(st *secSweepStore) {
			st.failWith = errors.New("pq: " + canary + " at /app/internal/store/jobs.go:88")
		})
		assert.Greater(t, failures, 20, "the sweep must reach handlers that surface a store failure")
	})

	t.Run("SEC-043 a panic in a handler is not echoed in the response", func(t *testing.T) {
		_, failures := run(t, func(st *secSweepStore) {
			st.panicWith = "panic: " + canary
		})
		assert.Greater(t, failures, 20, "the sweep must reach handlers that panic")
	})
}

// TestSecurityQueryStringLogs sends secrets in the query string and checks
// the request log never repeats them.
func TestSecurityQueryStringLogs(t *testing.T) {
	t.Run("SEC-033 secret query parameters are redacted in the request log", func(t *testing.T) {
		logs := secSecretsCaptureLogs(t)
		srv, _ := newSecSecretsServer(t)

		params := []string{"token", "api_key", "access_token", "password", "secret", "signature", "authorization", "client_secret"}
		for _, p := range params {
			// An unauthenticated request is refused with a 401, which is always
			// logged, so the log line for it must carry the sanitized query.
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/jobs?"+p+"="+secSweepRequestSecret+"-"+p, nil))
			require.Equal(t, http.StatusUnauthorized, w.Code)
		}

		assert.NotContains(t, logs.String(), secSweepRequestSecret)
		assert.Contains(t, logs.String(), `"path":"/v1/jobs"`, "the request log must record the route")
		assert.Contains(t, logs.String(), `"query"`, "the request log must record the query keys")
	})
}
