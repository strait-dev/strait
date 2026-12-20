package rest

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

const secSigSecret = "inbound-signing-secret"

// secSigSource is an event source with the given signature settings, whose
// secret is sealed with the key the test server holds.
func secSigSource(t *testing.T, algorithm, header string, secret []byte) *domain.EventSource {
	t.Helper()
	enc, err := straitcrypto.NewEncryptor(strings.Repeat("k", 32))
	require.NoError(t, err)
	src := &domain.EventSource{ID: "src-sig", ProjectID: secSweepOwner, Name: "sig-source", Enabled: true, SignatureHeader: header, SignatureAlgorithm: algorithm}
	if secret != nil {
		sealed, err := enc.Encrypt(secret)
		require.NoError(t, err)
		src.SignatureSecretEnc = sealed
	}
	return src
}

// secSigHarness is a server whose one event source is src, with a replay
// store that remembers claimed keys and a record of what was dispatched.
type secSigHarness struct {
	srv *Server
	st  *secSweepStore

	mu         sync.Mutex
	claimed    map[string]bool
	claimCalls int
	subsListed int
}

func newSecSigHarness(t *testing.T, src *domain.EventSource, withEncryptor bool) *secSigHarness {
	t.Helper()
	h := &secSigHarness{claimed: map[string]bool{}}
	h.st = newSecSweepStore()
	h.st.GetEventSourceByNameFunc = func(context.Context, string, string) (*domain.EventSource, error) { return src, nil }
	h.st.ListEventSubscriptionsBySourceFunc = func(context.Context, store.TenantScope, string) ([]domain.EventSubscription, error) {
		h.mu.Lock()
		h.subsListed++
		h.mu.Unlock()
		return nil, nil
	}
	h.st.TryAcquireIdempotencyKeyFunc = func(_ context.Context, _ store.ProjectScope, key string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.claimCalls++
		if h.claimed[key] {
			return store.IdempotencyPending, 0, nil, nil, nil
		}
		h.claimed[key] = true
		return store.IdempotencyAcquired, 0, nil, nil, nil
	}
	h.st.DeleteIdempotencyKeyFunc = func(_ context.Context, _ store.ProjectScope, key string) (int64, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.claimed, key)
		return 1, nil
	}
	cfg := &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey, SecretEncryptionKey: strings.Repeat("k", 32)}
	deps := ServerDeps{Config: cfg, Store: h.st, Queue: &mockQueue{}, PubSub: &mockPublisher{}}
	if withEncryptor {
		enc, err := straitcrypto.NewEncryptor(strings.Repeat("k", 32))
		require.NoError(t, err)
		deps.Encryptor = enc
	}
	h.srv = NewServer(deps)
	t.Cleanup(h.srv.Close)
	return h
}

func (h *secSigHarness) dispatch(header, value, payload string) *httptest.ResponseRecorder {
	body := `{"source":"sig-source","project_id":"` + secSweepOwner + `","payload":` + payload + `}`
	r := secSweepRequest(http.MethodPost, "/v2/events", secSweepOwner, body)
	if value != "" {
		r.Header.Set(header, value)
	}
	w := httptest.NewRecorder()
	h.srv.ServeHTTP(w, r)
	return w
}

func (h *secSigHarness) dispatched() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.subsListed
}

func (h *secSigHarness) claims() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.claimCalls
}

func secSigHMAC(secret, signed string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(signed))
	return hex.EncodeToString(mac.Sum(nil))
}

// secSigAlgorithms are the inbound schemes, each with how a valid header is
// built for a payload at a time.
var secSigAlgorithms = []struct {
	name   string
	header string
	sign   func(secret, payload string, at time.Time) string
}{
	{"hmac-sha256", "X-Sig", func(s, p string, _ time.Time) string { return "sha256=" + secSigHMAC(s, p) }},
	{"github-sha256", "X-Hub-Signature-256", func(s, p string, _ time.Time) string { return "sha256=" + secSigHMAC(s, p) }},
	{"stripe-v1", "Stripe-Signature", func(s, p string, at time.Time) string {
		ts := strconv.FormatInt(at.Unix(), 10)
		return "t=" + ts + ",v1=" + secSigHMAC(s, ts+"."+p)
	}},
}

const secSigPayload = `{"event":"deploy","version":"1.0"}`

func TestSecurityInboundSignatures(t *testing.T) {
	t.Parallel()

	for _, algo := range secSigAlgorithms {
		t.Run(algo.name, func(t *testing.T) {
			t.Parallel()

			src := secSigSource(t, algo.name, algo.header, []byte(secSigSecret))

			t.Run("SEC-047 a valid signature is accepted", func(t *testing.T) {
				t.Parallel()

				h := newSecSigHarness(t, src, true)
				w := h.dispatch(algo.header, algo.sign(secSigSecret, secSigPayload, time.Now()), secSigPayload)
				assert.Equal(t, http.StatusCreated, w.Code, w.Body.String())
				assert.Equal(t, 1, h.dispatched(), "a verified event reaches its subscriptions")
			})

			t.Run("SEC-047 a missing, wrong, or malformed signature is refused and stores nothing", func(t *testing.T) {
				t.Parallel()

				valid := algo.sign(secSigSecret, secSigPayload, time.Now())
				bad := map[string]string{
					"missing":            "",
					"wrong secret":       algo.sign("another-secret", secSigPayload, time.Now()),
					"garbage":            "not-a-signature",
					"empty digest":       strings.Replace(valid, valid[strings.LastIndex(valid, "=")+1:], "", 1),
					"truncated digest":   valid[:len(valid)-8],
					"digest with suffix": valid + "00",
					"uppercase digest":   valid[:strings.LastIndex(valid, "=")+1] + strings.ToUpper(valid[strings.LastIndex(valid, "=")+1:]),
					"whitespace padded":  " " + valid + " ",
					"very long":          strings.Repeat("a", 64*1024),
				}
				for name, value := range bad {
					t.Run(name, func(t *testing.T) {
						t.Parallel()

						h := newSecSigHarness(t, src, true)
						w := h.dispatch(algo.header, value, secSigPayload)
						assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
						assert.Equal(t, 0, h.dispatched(), "an unverified event must not reach its subscriptions")
						assert.Equal(t, 0, h.claims(), "an unverified event must not claim a replay key")
						assert.Empty(t, h.st.mutationsSince(0), "an unverified event must change nothing")
					})
				}
			})

			t.Run("SEC-054 a payload changed by one byte is refused", func(t *testing.T) {
				t.Parallel()

				signed := algo.sign(secSigSecret, secSigPayload, time.Now())
				tried := 0
				for i := range len(secSigPayload) {
					if secSigPayload[i] == '"' || secSigPayload[i] == '{' || secSigPayload[i] == '}' || secSigPayload[i] == ':' || secSigPayload[i] == ',' {
						continue
					}
					tampered := []byte(secSigPayload)
					tampered[i] ^= 0x01
					if string(tampered) == secSigPayload || bytes.ContainsRune(tampered, '\\') {
						continue
					}
					h := newSecSigHarness(t, src, true)
					w := h.dispatch(algo.header, signed, string(tampered))
					if w.Code == http.StatusBadRequest || w.Code == http.StatusUnprocessableEntity {
						continue
					}
					tried++
					assert.Equal(t, http.StatusUnauthorized, w.Code, "byte %d changed: %s", i, w.Body.String())
					assert.Equal(t, 0, h.dispatched())
				}
				assert.GreaterOrEqual(t, tried, 10, "the test must change enough bytes to mean something")
			})

			t.Run("SEC-055 the same body and signature twice is accepted once", func(t *testing.T) {
				t.Parallel()

				h := newSecSigHarness(t, src, true)
				sig := algo.sign(secSigSecret, secSigPayload, time.Now())

				first := h.dispatch(algo.header, sig, secSigPayload)
				second := h.dispatch(algo.header, sig, secSigPayload)

				assert.Equal(t, http.StatusCreated, first.Code, first.Body.String())
				assert.Equal(t, http.StatusUnauthorized, second.Code, second.Body.String())
				assert.Equal(t, 1, h.dispatched(), "the replayed event must not dispatch again")
			})

			if algo.name == "stripe-v1" {
				t.Run("SEC-055 mutating a valid stripe header does not bypass replay protection", func(t *testing.T) {
					t.Parallel()

					h := newSecSigHarness(t, src, true)
					sig := algo.sign(secSigSecret, secSigPayload, time.Now())
					mutated := sig + ",v1=0000000000000000000000000000000000000000000000000000000000000000"

					first := h.dispatch(algo.header, sig, secSigPayload)
					second := h.dispatch(algo.header, mutated, secSigPayload)

					assert.Equal(t, http.StatusCreated, first.Code, first.Body.String())
					assert.Equal(t, http.StatusUnauthorized, second.Code, second.Body.String())
					assert.Equal(t, 1, h.dispatched(), "a mutated replay of the same signed event must not dispatch again")
				})
			}

			t.Run("SEC-055 a replay guard that is down refuses the event", func(t *testing.T) {
				t.Parallel()

				h := newSecSigHarness(t, src, true)
				h.st.TryAcquireIdempotencyKeyFunc = func(context.Context, store.ProjectScope, string, string, time.Duration) (string, int, http.Header, []byte, error) {
					return "", 0, nil, nil, context.DeadlineExceeded
				}
				w := h.dispatch(algo.header, algo.sign(secSigSecret, secSigPayload, time.Now()), secSigPayload)
				assert.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
				assert.Equal(t, 0, h.dispatched())
			})
		})
	}

	t.Run("stripe-v1 timestamps", func(t *testing.T) {
		t.Parallel()

		src := secSigSource(t, "stripe-v1", "Stripe-Signature", []byte(secSigSecret))
		sign := secSigAlgorithms[2].sign

		t.Run("SEC-056 a timestamp outside the window is refused before a replay key is claimed", func(t *testing.T) {
			t.Parallel()

			for name, at := range map[string]time.Time{
				"an hour old":        time.Now().Add(-time.Hour),
				"just past the edge": time.Now().Add(-6 * time.Minute),
				"an hour in future":  time.Now().Add(time.Hour),
				"just beyond future": time.Now().Add(6 * time.Minute),
				"the start of epoch": time.Unix(0, 0),
				"far in the future":  time.Now().AddDate(10, 0, 0),
			} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()

					h := newSecSigHarness(t, src, true)
					w := h.dispatch("Stripe-Signature", sign(secSigSecret, secSigPayload, at), secSigPayload)
					assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
					assert.Equal(t, 0, h.dispatched())
					assert.Equal(t, 0, h.claims())
				})
			}
		})

		t.Run("SEC-056 a timestamp inside the window is accepted", func(t *testing.T) {
			t.Parallel()

			for name, at := range map[string]time.Time{
				"now":              time.Now(),
				"a minute old":     time.Now().Add(-time.Minute),
				"a minute ahead":   time.Now().Add(time.Minute),
				"four minutes old": time.Now().Add(-4 * time.Minute),
			} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()

					h := newSecSigHarness(t, src, true)
					w := h.dispatch("Stripe-Signature", sign(secSigSecret, secSigPayload, at), secSigPayload)
					assert.Equal(t, http.StatusCreated, w.Code, w.Body.String())
				})
			}
		})

		t.Run("SEC-056 a signed timestamp cannot be swapped for a fresh one", func(t *testing.T) {
			t.Parallel()

			old := time.Now().Add(-time.Hour)
			sig := sign(secSigSecret, secSigPayload, old)
			fresh := strings.Replace(sig, "t="+strconv.FormatInt(old.Unix(), 10), "t="+strconv.FormatInt(time.Now().Unix(), 10), 1)
			h := newSecSigHarness(t, src, true)
			w := h.dispatch("Stripe-Signature", fresh, secSigPayload)
			assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
			assert.Equal(t, 0, h.dispatched())
		})
	})
}

// TestSecuritySignatureFailsClosed checks that a source whose signature
// settings are broken refuses events rather than accepting them unverified.
func TestSecuritySignatureFailsClosed(t *testing.T) {
	t.Parallel()

	good := func(t *testing.T) *domain.EventSource {
		t.Helper()
		return secSigSource(t, "hmac-sha256", "X-Sig", []byte(secSigSecret))
	}
	signed := "sha256=" + secSigHMAC(secSigSecret, secSigPayload)

	cases := map[string]struct {
		src           func(t *testing.T) *domain.EventSource
		withEncryptor bool
	}{
		"algorithm without a header": {func(t *testing.T) *domain.EventSource {
			t.Helper()
			s := good(t)
			s.SignatureHeader = ""
			return s
		}, true},
		"algorithm without a secret": {func(t *testing.T) *domain.EventSource {
			t.Helper()
			s := good(t)
			s.SignatureSecretEnc = nil
			return s
		}, true},
		"secret that does not decrypt": {func(t *testing.T) *domain.EventSource {
			t.Helper()
			s := good(t)
			s.SignatureSecretEnc = []byte("not-ciphertext")
			return s
		}, true},
		"no encryptor on the server": {good, false},
		"unsupported algorithm": {func(t *testing.T) *domain.EventSource {
			t.Helper()
			s := good(t)
			s.SignatureAlgorithm = "md5"
			return s
		}, true},
		"header without an algorithm": {func(t *testing.T) *domain.EventSource {
			t.Helper()
			s := good(t)
			s.SignatureAlgorithm = ""
			return s
		}, true},
		"secret without an algorithm": {func(t *testing.T) *domain.EventSource {
			t.Helper()
			s := good(t)
			s.SignatureAlgorithm = ""
			s.SignatureHeader = ""
			return s
		}, true},
	}
	for name, tc := range cases {
		t.Run("SEC-048 "+name+" refuses the event", func(t *testing.T) {
			t.Parallel()

			h := newSecSigHarness(t, tc.src(t), tc.withEncryptor)
			w := h.dispatch("X-Sig", signed, secSigPayload)
			assert.GreaterOrEqual(t, w.Code, 400, "the event must not be accepted: %s", w.Body.String())
			assert.NotEqual(t, http.StatusOK, w.Code)
			assert.Equal(t, 0, h.dispatched(), "an event the source cannot verify must not reach its subscriptions")
			assert.Empty(t, h.st.mutationsSince(0))
		})
	}

	t.Run("SEC-048 a source with no signature settings at all accepts events", func(t *testing.T) {
		t.Parallel()

		h := newSecSigHarness(t, secSigSource(t, "", "", nil), true)
		w := h.dispatch("X-Sig", "", secSigPayload)
		assert.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Equal(t, 1, h.dispatched())
	})
}
