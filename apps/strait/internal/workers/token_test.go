package workers

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// tokenStream is the key side of one open stream: its token, its deadlines and its
// refreshes, with a fake store and no transport. Its tests run in a synctest
// bubble, so five minutes pass at once and to the nanosecond.
type tokenStream struct {
	svc    *workerService
	cw     *ConnectedWorker
	latest *workerv1.ConnectionToken
	ended  chan error
	sent   chan *workerv1.ServerMessage
	expiry chan []byte
	start  time.Time
	reads  int
	// key and err are what the store answers.
	key *domain.APIKey
	err error
}

func openTokenStream(t *testing.T, key *domain.APIKey) *tokenStream {
	t.Helper()
	s := &tokenStream{key: key, ended: make(chan error, 2), sent: make(chan *workerv1.ServerMessage, 4), expiry: make(chan []byte, 1), start: time.Now()}
	s.svc = &workerService{
		registry: NewConnectionRegistry(), tokenSigningKey: testTokenSigningKey,
		apiKeyByID: func(_ context.Context, projectID, apiKeyID string) (*domain.APIKey, error) {
			assert.Equal(t, "proj-1", projectID, "the key is read in the project of the stream")
			assert.Equal(t, "key-1", apiKeyID)
			s.reads++
			if s.err != nil {
				return nil, s.err
			}
			copied := *s.key
			return &copied, nil
		},
		apiKeyResolver: apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
			assert.Fail(t, "a refresh used the auth cache")
			return nil, store.ErrAPIKeyNotFound
		}),
	}
	s.cw = newConnectedWorkerFromRegistration(registrationMessage("worker-1", "default").GetRegistration(), key, key.ProjectID, s.sent)
	var err error
	s.cw.token, s.latest, err = s.svc.newStreamToken(key, "worker-1", time.Now())
	require.NoError(t, err)
	require.NoError(t, s.svc.registry.Register(s.cw))

	ctx, cancel := context.WithCancel(t.Context())
	wg := tasks.New(t)
	end, hasEnd := workerAPIKeyExpiresAt(key)
	s.svc.listenForAPIKeyExpiry(ctx, wg, s.ended, end, hasEnd,
		pubsub.NewSubscription(s.expiry, func() {}), s.cw, key.ID, "worker-1", key.ProjectID)
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return s
}

// refresh shows token and returns the answer, or nil when there is none.
func (s *tokenStream) refresh(token string) *workerv1.ServerMessage {
	s.cw.token.requestRefresh(token)
	synctest.Wait()
	select {
	case msg := <-s.sent:
		if next := msg.GetConnectionToken(); next != nil {
			s.latest = next
		}
		return msg
	default:
		return nil
	}
}

// endedWith is why the stream ended, or a failure when it is open.
func (s *tokenStream) endedWith(t *testing.T) error {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-s.ended:
		return err
	default:
		require.FailNow(t, "the stream is still open")
		return nil
	}
}

func (s *tokenStream) requireOpen(t *testing.T, why string) {
	t.Helper()
	synctest.Wait()
	require.Empty(t, s.ended, why)
}

func TestWRK011_TokenIsRefreshedOnTheOpenStream(t *testing.T) {
	t.Parallel()

	t.Run("WRK-011 the stream outlives many tokens and no token outlives five minutes", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			assert.Equal(t, (200 * time.Second).Milliseconds(), s.latest.GetRefreshAfterMs(), "two thirds of five minutes")
			seen := append(make([]string, 0, 6), s.latest.GetToken())
			for range 5 {
				time.Sleep(time.Duration(s.latest.GetRefreshAfterMs()) * time.Millisecond)
				require.NotNil(t, s.refresh(s.latest.GetToken()).GetConnectionToken())
				assert.LessOrEqual(t, time.Until(s.latest.GetExpiresAt().AsTime()), connectionTokenTTL)
				assert.NotContains(t, seen, s.latest.GetToken())
				seen = append(seen, s.latest.GetToken())
			}
			s.requireOpen(t, "refreshed streams stay open")
			require.Greater(t, time.Since(s.start), 3*connectionTokenTTL)
			assert.Equal(t, 5, s.reads, "each refresh reads the key")
		})
	})

	t.Run("WRK-011 a stream that stops refreshing ends with its token and may reconnect", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			time.Sleep(connectionTokenTTL - time.Millisecond)
			s.requireOpen(t, "the token is not over yet")
			time.Sleep(time.Millisecond)
			err := s.endedWith(t)
			require.ErrorIs(t, err, errConnectionTokenEnded)
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED, refusalOf(t, err).GetCode())
			assert.Equal(t, "token_ended", streamDisconnectReason(err))
		})
	})

	t.Run("WRK-011 a token never outlives its key", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			key := liveWorkerKey()
			end := time.Now().Add(2 * time.Minute)
			key.ExpiresAt = &end
			s := openTokenStream(t, key)
			assert.True(t, s.latest.GetExpiresAt().AsTime().Equal(end))
			time.Sleep(90 * time.Second)
			require.NotNil(t, s.refresh(s.latest.GetToken()))
			assert.True(t, s.latest.GetExpiresAt().AsTime().Equal(end), "a refresh does not move it")
			time.Sleep(30*time.Second - time.Millisecond)
			s.requireOpen(t, "SDK-072 the key is not over yet")
			time.Sleep(time.Millisecond)
			require.ErrorIs(t, s.endedWith(t), errAPIKeyExpired, "SDK-072 the stream ends with the key")
		})
	})

	t.Run("WRK-011 an end the key got meanwhile bounds the new token and the stream", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			time.Sleep(time.Minute)
			grace := time.Now().Add(time.Minute)
			rotated := liveWorkerKey()
			rotated.GraceExpiresAt = &grace
			s.key = rotated
			require.NotNil(t, s.refresh(s.latest.GetToken()))
			assert.True(t, s.latest.GetExpiresAt().AsTime().Equal(grace))
			time.Sleep(time.Minute)
			require.ErrorIs(t, s.endedWith(t), errAPIKeyExpired)
		})
	})
}

// The key is checked on every refresh, and the token proves nothing about it.
func TestWRK012_RefreshAfterTheKeyEnded(t *testing.T) {
	t.Parallel()
	past := func() *time.Time {
		at := time.Now().Add(-time.Second)
		return &at
	}

	for name, tc := range map[string]struct {
		change func(*tokenStream)
		want   error
	}{
		"WRK-012 revoked":       {func(s *tokenStream) { s.key.RevokedAt = past() }, errAPIKeyRevoked},
		"WRK-012 deleted":       {func(s *tokenStream) { s.err = store.ErrAPIKeyNotFound }, errAPIKeyRevoked},
		"WRK-012 expired":       {func(s *tokenStream) { s.key.ExpiresAt = past() }, errAPIKeyExpired},
		"WRK-012 grace over":    {func(s *tokenStream) { s.key.GraceExpiresAt = past() }, errAPIKeyExpired},
		"WRK-012 scope lost":    {func(s *tokenStream) { s.key.Scopes = []string{domain.PermissionJobsRead} }, errAPIKeyRevoked},
		"WRK-012 environment":   {func(s *tokenStream) { s.key.EnvironmentID = "env-2" }, errAPIKeyRevoked},
		"WRK-012 whole project": {func(s *tokenStream) { s.key.EnvironmentID = "" }, errAPIKeyRevoked},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s := openTokenStream(t, liveWorkerKey())
				other := &ConnectedWorker{
					WorkerID: "worker-2", ProjectID: "proj-1", APIKeyID: "key-1", Status: "active", revokeCh: make(chan struct{}),
				}
				require.NoError(t, s.svc.registry.Register(other))
				tc.change(s)

				answer := s.refresh(s.latest.GetToken())

				assert.Nil(t, answer, "an ended key gets no token")
				err := s.endedWith(t)
				require.ErrorIs(t, err, tc.want)
				assert.Equal(t, codes.Unauthenticated, status.Code(err))
				assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_CREDENTIAL_ENDED, refusalOf(t, err).GetCode())
				select {
				case <-other.revokeCh:
				default:
					assert.Fail(t, "the other streams of the key stayed open")
				}
			})
		})
	}
}

func TestWRK012_RefreshWhenTheKeyCannotBeRead(t *testing.T) {
	t.Parallel()

	t.Run("WRK-012 the worker is told to ask again and the next try works", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			time.Sleep(200 * time.Second)
			s.err = errors.New("connection refused")
			detail := s.refresh(s.latest.GetToken()).GetError()
			require.NotNil(t, detail)
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, detail.GetCode())
			assert.Equal(t, tokenRefreshRetryAfter.Milliseconds(), detail.GetRetryAfterMs())
			assert.NotContains(t, detail.GetMessage(), "refused", "the reason stays in the server log")

			s.err = nil
			time.Sleep(tokenRefreshRetryAfter)
			require.NotNil(t, s.refresh(s.latest.GetToken()).GetConnectionToken())
			time.Sleep(200 * time.Second)
			s.requireOpen(t, "the new token counts")
		})
	})

	t.Run("WRK-012 an outage never lets the stream outlive its token", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			s.err = errors.New("connection refused")
			for time.Since(s.start) < connectionTokenTTL-tokenRefreshRetryAfter {
				time.Sleep(tokenRefreshRetryAfter)
				require.NotNil(t, s.refresh(s.latest.GetToken()).GetError())
			}
			time.Sleep(tokenRefreshRetryAfter)
			require.ErrorIs(t, s.endedWith(t), errConnectionTokenEnded)
		})
	})

	t.Run("WRK-012 a store that never answers does not hold the deadline back", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			s.svc.apiKeyByID = func(ctx context.Context, _, _ string) (*domain.APIKey, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			time.Sleep(time.Minute)
			s.cw.token.requestRefresh(s.latest.GetToken())
			time.Sleep(connectionTokenTTL - time.Minute)
			require.ErrorIs(t, s.endedWith(t), errConnectionTokenEnded)
		})
	})
}

// A stream takes only the tokens it was given. One of another tenant, worker or key
// ends the stream that shows it, and reads or ends nothing else.
func TestWRK013_ForeignTokenIsRefused(t *testing.T) {
	t.Parallel()
	own := straitcrypto.ConnectionTokenClaims{ProjectID: "proj-1", EnvironmentID: "env-1", WorkerID: "worker-1", APIKeyID: "key-1"}

	for name, forge := range map[string]func(now time.Time) (string, error){
		"WRK-013 another project": func(now time.Time) (string, error) {
			claims := own
			claims.ProjectID = "proj-2"
			return straitcrypto.SignConnectionToken(testTokenSigningKey, claims, now, now.Add(time.Minute))
		},
		"WRK-013 another environment": func(now time.Time) (string, error) {
			claims := own
			claims.EnvironmentID = "env-2"
			return straitcrypto.SignConnectionToken(testTokenSigningKey, claims, now, now.Add(time.Minute))
		},
		"WRK-013 another worker": func(now time.Time) (string, error) {
			claims := own
			claims.WorkerID = "worker-2"
			return straitcrypto.SignConnectionToken(testTokenSigningKey, claims, now, now.Add(time.Minute))
		},
		"WRK-013 another key": func(now time.Time) (string, error) {
			claims := own
			claims.APIKeyID = "key-2"
			return straitcrypto.SignConnectionToken(testTokenSigningKey, claims, now, now.Add(time.Minute))
		},
		"WRK-013 another signing key": func(now time.Time) (string, error) {
			return straitcrypto.SignConnectionToken("another-signing-key-of-32-bytes-or-so", own, now, now.Add(time.Minute))
		},
		"WRK-013 replayed after its end": func(now time.Time) (string, error) {
			return straitcrypto.SignConnectionToken(testTokenSigningKey, own, now.Add(-2*time.Minute), now.Add(-time.Minute))
		},
		"WRK-013 a run token": func(now time.Time) (string, error) {
			return straitcrypto.SignRunToken(testTokenSigningKey, straitcrypto.RunTokenClaims{Attempt: 1}, now.Add(time.Minute))
		},
		"WRK-013 garbage": func(time.Time) (string, error) { return "not-a-token", nil },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s := openTokenStream(t, liveWorkerKey())
				victim := &ConnectedWorker{
					WorkerID: "worker-2", ProjectID: "proj-1", APIKeyID: "key-1", Status: "active", revokeCh: make(chan struct{}),
				}
				require.NoError(t, s.svc.registry.Register(victim))
				token, err := forge(time.Now())
				require.NoError(t, err)

				answer := s.refresh(token)

				assert.Nil(t, answer)
				err = s.endedWith(t)
				require.ErrorIs(t, err, errConnectionTokenRefused)
				assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_AUTH_FAILED, refusalOf(t, err).GetCode())
				assert.NotContains(t, err.Error(), token)
				assert.Zero(t, s.reads, "a foreign token costs no database read")
				select {
				case <-victim.revokeCh:
					assert.Fail(t, "the stream of another worker was closed")
				default:
				}
			})
		})
	}
}

// A revocation whose message is lost, with no sign that it was, ends the stream
// within one token life (specs/streamauth).
func TestSDK071_WRK223_LostRevocationEndsWithinOneTokenLife(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openTokenStream(t, liveWorkerKey())
		time.Sleep(200 * time.Second)
		require.NotNil(t, s.refresh(s.latest.GetToken()))
		revokedAt := time.Now()
		s.key.RevokedAt = &revokedAt

		time.Sleep(time.Duration(s.latest.GetRefreshAfterMs()) * time.Millisecond)
		require.Nil(t, s.refresh(s.latest.GetToken()))

		require.ErrorIs(t, s.endedWith(t), errAPIKeyRevoked)
		assert.LessOrEqual(t, time.Since(revokedAt), connectionTokenTTL)
	})
}

func TestSDK072_RotationGraceSignal(t *testing.T) {
	t.Parallel()

	t.Run("SDK-072 the stream stays open through the grace and ends with it", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s := openTokenStream(t, liveWorkerKey())
			grace := time.Now().Add(time.Minute)
			s.expiry <- []byte(grace.UTC().Format(time.RFC3339Nano))
			time.Sleep(time.Minute - time.Millisecond)
			s.requireOpen(t, "the grace is not over")
			time.Sleep(time.Millisecond)
			require.ErrorIs(t, s.endedWith(t), errAPIKeyExpired)
		})
	})

	t.Run("SDK-072 WRK-222 a grace later than the key's own expiry does not extend the stream", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			key := liveWorkerKey()
			end := time.Now().Add(time.Minute)
			key.ExpiresAt = &end
			s := openTokenStream(t, key)
			s.expiry <- []byte(end.Add(time.Hour).UTC().Format(time.RFC3339Nano))
			time.Sleep(time.Minute)
			require.ErrorIs(t, s.endedWith(t), errAPIKeyExpired)
		})
	})
}

// A worker that reconnects under its own ID must not read on its old stream that
// its key was revoked: an SDK stops for good on that answer.
func TestReplacedStreamIsNotToldItsKeyEnded_WRK221(t *testing.T) {
	t.Parallel()

	svc := &workerService{registry: NewConnectionRegistry()}
	open := func() *ConnectedWorker {
		return newConnectedWorkerFromRegistration(registrationMessage("worker-1", "default").GetRegistration(), liveWorkerKey(), "proj-1",
			make(chan *workerv1.ServerMessage, 1))
	}
	first := open()
	first.handoff = newStreamHandoff()
	require.NoError(t, svc.registry.Register(first))
	ended := make(chan error, 1)
	wg := tasks.New(t)
	svc.listenForAPIKeyRevocation(t.Context(), wg, ended, closedPubSubSubscription(t), first, "key-1", "worker-1", "proj-1")

	require.NoError(t, svc.registry.Register(open()))

	err := requireLoopErr(t, ended)
	require.ErrorIs(t, err, errStreamReplaced)
	assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE, refusalOf(t, err).GetCode())
	wg.Wait()
}

func TestTokenRefreshMessageBounds(t *testing.T) {
	t.Parallel()
	refresh := func(token string) *workerv1.WorkerMessage {
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TokenRefresh{TokenRefresh: &workerv1.TokenRefresh{Token: token}}}
	}
	now := time.Now()
	require.Error(t, validateWorkerMessage(refresh(""), now))
	require.Error(t, validateWorkerMessage(refresh(strings.Repeat("t", maxConnectionTokenBytes+1)), now))
	longest, err := straitcrypto.SignConnectionToken(testTokenSigningKey, straitcrypto.ConnectionTokenClaims{
		ProjectID: strings.Repeat("p", 36), EnvironmentID: strings.Repeat("e", 36), APIKeyID: strings.Repeat("k", 36),
		WorkerID: strings.Repeat("w", maxWorkerIDLen),
	}, now, now.Add(time.Minute))
	require.NoError(t, err)
	require.NoError(t, validateWorkerMessage(refresh(longest), now), "the longest token there is fits")

	// A worker that asks without end is refused like one that sends garbage, so the
	// reads it causes are bounded.
	clock := &fakeClock{now: now}
	guard := newWorkerStreamGuardWithClock(nil, clock.Now)
	guard.token = &streamToken{asked: make(chan string, 100)}
	closed := false
	for range 100 {
		handle, err := guard.admit(t.Context(), "w", refresh("t"))
		assert.False(t, handle, "the guard keeps a refresh away from the message handlers")
		if err != nil {
			require.ErrorIs(t, err, errTooManyMalformedMessages)
			closed = true
			break
		}
	}
	assert.Len(t, guard.token.asked, tokenRefreshesBurst)
	assert.True(t, closed)
}

func TestNewStreamToken_NeedsASigningKey(t *testing.T) {
	t.Parallel()
	_, _, err := (&workerService{}).newStreamToken(liveWorkerKey(), "worker-1", time.Now())
	require.Error(t, err, "a token nobody can check must not be issued")

	cfg := testConfig()
	cfg.JWTSigningKey = ""
	_, err = NewServer(cfg, nil, noopPub{})
	require.ErrorContains(t, err, "JWT_SIGNING_KEY")
}

// badWorkerKeys are the keys that cannot connect a worker, each for another reason.
func badWorkerKeys() map[string]keyRead {
	past := time.Now().Add(-time.Hour)
	with := func(change func(*domain.APIKey)) keyRead {
		key := liveWorkerKey()
		change(key)
		return keyRead{key: key}
	}
	return map[string]keyRead{
		"without the scope": with(func(k *domain.APIKey) { k.Scopes = []string{domain.PermissionJobsRead} }),
		"expired":           with(func(k *domain.APIKey) { k.ExpiresAt = &past }),
		"revoked":           with(func(k *domain.APIKey) { k.RevokedAt = &past }),
		"past its grace":    with(func(k *domain.APIKey) { k.GraceExpiresAt = &past }),
		"unknown":           {err: store.ErrAPIKeyNotFound},
	}
}

// TestSDK070_BadKeysGetOneAnswer: who holds a key that does not connect must not
// learn why, neither from the answer nor from the work the server does for it.
func TestSDK070_BadKeysGetOneAnswer(t *testing.T) {
	t.Parallel()

	var first *status.Status
	for name, read := range badWorkerKeys() {
		lookups := 0
		limiter := &fakeGRPCAuthLimiter{}
		svc := connectService(liveWorkerKey())
		svc.authLimiter = limiter
		svc.apiKeyResolver = apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
			lookups++
			return read.key, read.err
		})
		stream := newUnitWorkerStream(bearerContext(t.Context(), testRawKey))
		stream.recvCh <- registrationWithVersion(testProtocolVersion)

		err := svc.StreamTasks(stream)

		got := status.Convert(err)
		if first == nil {
			first = got
		}
		assert.True(t, proto.Equal(first.Proto(), got.Proto()), "SDK-070 a key %s answers %v, another %v", name, got, first)
		assert.Equal(t, codes.Unauthenticated, got.Code(), name)
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_AUTH_FAILED, refusalOf(t, err).GetCode(), name)
		assert.Equal(t, 1, lookups, "SDK-070 every key costs one lookup, also one %s", name)
		assert.Len(t, limiter.failures, 1, "every refusal counts against the address")
		assert.Empty(t, stream.sentCh, name)
		assert.Empty(t, svc.registry.Snapshot(), name)
	}
}

// The answers also take the same time. The store answers at once here, so what is
// left is the server's own work; a bound of half a millisecond is far below what
// the network hides and far above the noise of a busy machine's median.
//
//nolint:paralleltest // It measures time, which the other tests would disturb.
func TestSDK070_BadKeysTakeTheSameTime(t *testing.T) {
	medians := map[string]time.Duration{}
	for name, read := range badWorkerKeys() {
		resolver := apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) { return read.key, read.err })
		ctx := bearerContext(t.Context(), testRawKey)
		took := make([]time.Duration, 0, 501)
		for range cap(took) {
			began := time.Now()
			_, err := resolveAPIKeyFromContextWithResolver(ctx, resolver)
			took = append(took, time.Since(began))
			require.ErrorIs(t, err, errInvalidAPIKey)
		}
		slices.Sort(took)
		medians[name] = took[len(took)/2]
	}
	for name, median := range medians {
		assert.InDelta(t, medians["unknown"], median, float64(500*time.Microsecond), "SDK-070 a key %s: %v", name, medians)
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

//nolint:paralleltest // It replaces the process logger.
func TestWRK159_TokensAreNotLogged(t *testing.T) {
	logs := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)

	foreign, err := straitcrypto.SignConnectionToken(testTokenSigningKey,
		straitcrypto.ConnectionTokenClaims{ProjectID: "proj-2", WorkerID: "worker-1", APIKeyID: "key-1"}, time.Now(), time.Now().Add(time.Minute))
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		s := openTokenStream(t, liveWorkerKey())
		tokens := append(make([]string, 0, 3), s.latest.GetToken())
		s.err = errors.New("connection refused")
		require.NotNil(t, s.refresh(s.latest.GetToken()).GetError())
		s.err = nil
		time.Sleep(time.Second)
		require.NotNil(t, s.refresh(s.latest.GetToken()).GetConnectionToken())
		tokens = append(tokens, s.latest.GetToken())
		s.refresh(foreign)
		require.ErrorIs(t, s.endedWith(t), errConnectionTokenRefused)

		written := logs.String()
		require.Contains(t, written, "connection token refused", "the refusal itself is logged")
		for _, token := range append(tokens, foreign) {
			for part := range strings.SplitSeq(token, ".") {
				assert.NotContains(t, written, part)
			}
		}
	})
}
