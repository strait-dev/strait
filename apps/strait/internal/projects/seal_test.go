package projects_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"strait/internal/crypto"
	"strait/internal/crypto/keyprovidertest"
	"strait/internal/crypto/kmsfake"
	"strait/internal/projects"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

var sealScope = projects.Scope{ProjectID: "project-a", EnvironmentID: "environment-a"}

// scriptedKeys wraps a provider and fails its next calls with queued errors.
type scriptedKeys struct {
	crypto.KeyProvider

	mu    sync.Mutex
	fail  []error
	block bool
	calls int
}

func (s *scriptedKeys) next(ctx context.Context) error {
	s.mu.Lock()
	s.calls++
	block := s.block
	var err error
	if len(s.fail) > 0 {
		err, s.fail = s.fail[0], s.fail[1:]
	}
	s.mu.Unlock()
	if block {
		<-ctx.Done()
		return fmt.Errorf("%w: %w", crypto.ErrKeyStoreTimeout, ctx.Err())
	}
	return err
}

func (s *scriptedKeys) NewDataKey(ctx context.Context, scope crypto.KeyScope) (crypto.DataKey, error) {
	if err := s.next(ctx); err != nil {
		return crypto.DataKey{}, err
	}
	return s.KeyProvider.NewDataKey(ctx, scope)
}

func (s *scriptedKeys) UnwrapDataKey(ctx context.Context, scope crypto.KeyScope, w crypto.WrappedKey) (crypto.Secret, error) {
	if err := s.next(ctx); err != nil {
		return crypto.Secret{}, err
	}
	return s.KeyProvider.UnwrapDataKey(ctx, scope, w)
}

func (s *scriptedKeys) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func newLocalKeys(tb testing.TB) *crypto.LocalKeyProvider {
	tb.Helper()
	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("0123456789abcdef0123456789abcdef"))
	require.NoError(tb, err)
	return keys
}

func fastRetry() projects.SealerOption {
	return projects.WithKeyRetry(3, time.Millisecond, 4*time.Millisecond)
}

// sealTypedErrors are the outcomes Open may report for a damaged envelope.
var sealTypedErrors = []error{
	projects.ErrSealedInvalid,
	projects.ErrSealedByOtherProvider,
	projects.ErrKeyVersionUnavailable,
}

func isTypedSealError(err error) bool {
	for _, target := range sealTypedErrors {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// openEncoded parses and opens stored bytes, the way a reader of a column does.
func openEncoded(ctx context.Context, sealer *projects.Sealer, scope projects.Scope, data []byte) ([]byte, error) {
	sealed, err := projects.ParseSealed(data)
	if err != nil {
		return nil, err
	}
	return sealer.Open(ctx, scope, sealed)
}

func TestSealOpen(t *testing.T) {
	t.Parallel()
	sealer := projects.NewSealer(newLocalKeys(t))

	for name, plain := range map[string][]byte{
		"empty":  {},
		"text":   []byte("sk_live_4242424242"),
		"binary": {0x00, 0xff, 0x00, 0x7f},
		"1 MB":   bytes.Repeat([]byte("x"), 1<<20),
	} {
		t.Run("PROJ-063 the local provider round trips "+name+" without AWS", func(t *testing.T) {
			t.Parallel()
			sealed, err := sealer.Seal(t.Context(), sealScope, plain)
			require.NoError(t, err)
			encoded, err := sealed.MarshalBinary()
			require.NoError(t, err)

			got, err := openEncoded(t.Context(), sealer, sealScope, encoded)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(plain, got))
		})
	}

	t.Run("PROJ-065 the envelope records the key version it needs", func(t *testing.T) {
		t.Parallel()
		sealed, err := sealer.Seal(t.Context(), sealScope, []byte("v"))
		require.NoError(t, err)
		encoded, err := sealed.MarshalBinary()
		require.NoError(t, err)
		parsed, err := projects.ParseSealed(encoded)
		require.NoError(t, err)

		assert.Equal(t, crypto.LocalKeyProviderName, parsed.Provider)
		assert.NotEmpty(t, parsed.KeyID)
		assert.NotEmpty(t, parsed.KeyVersion)
		assert.Equal(t, sealed, parsed)
	})

	t.Run("PROJ-058 two seals of one value share no data key, nonce or ciphertext", func(t *testing.T) {
		t.Parallel()
		first, err := sealer.Seal(t.Context(), sealScope, []byte("same value"))
		require.NoError(t, err)
		second, err := sealer.Seal(t.Context(), sealScope, []byte("same value"))
		require.NoError(t, err)

		assert.NotEqual(t, first.WrappedKey, second.WrappedKey)
		assert.NotEqual(t, first.Nonce, second.Nonce)
		assert.NotEqual(t, first.Ciphertext, second.Ciphertext)
	})

	t.Run("PROJ-060 a value sealed for one scope does not open for another", func(t *testing.T) {
		t.Parallel()
		sealed, err := sealer.Seal(t.Context(), sealScope, []byte("v"))
		require.NoError(t, err)

		for name, other := range map[string]projects.Scope{
			"another environment": {ProjectID: sealScope.ProjectID, EnvironmentID: "environment-b"},
			"another project":     {ProjectID: "project-b", EnvironmentID: sealScope.EnvironmentID},
			"project wide":        {ProjectID: sealScope.ProjectID},
		} {
			got, err := sealer.Open(t.Context(), other, sealed)
			require.ErrorIs(t, err, projects.ErrSealedInvalid, name)
			assert.Nil(t, got, name)
		}
	})
}

func TestSealCorruption(t *testing.T) {
	t.Parallel()

	for _, harness := range keyprovidertest.Harnesses() {
		t.Run(harness.Name, func(t *testing.T) {
			t.Parallel()
			sealer := projects.NewSealer(harness.New(t), fastRetry(), projects.WithSealLogger(slog.New(slog.DiscardHandler)))
			sealed, err := sealer.Seal(t.Context(), sealScope, []byte("the secret value"))
			require.NoError(t, err)
			encoded, err := sealed.MarshalBinary()
			require.NoError(t, err)

			t.Run("PROJ-059 flipping any byte fails with a typed error", func(t *testing.T) {
				for i := range encoded {
					damaged := bytes.Clone(encoded)
					damaged[i] ^= 0x01
					got, err := openEncoded(t.Context(), sealer, sealScope, damaged)
					require.Error(t, err, "byte %d", i)
					require.True(t, isTypedSealError(err), "byte %d: %v", i, err)
					require.Nil(t, got, "byte %d", i)
				}
			})

			t.Run("PROJ-059 truncating or emptying fails with a typed error", func(t *testing.T) {
				for n := range len(encoded) {
					got, err := openEncoded(t.Context(), sealer, sealScope, encoded[:n])
					require.Error(t, err, "length %d", n)
					require.True(t, isTypedSealError(err), "length %d: %v", n, err)
					require.Nil(t, got, "length %d", n)
				}
				_, err := sealer.Open(t.Context(), sealScope, projects.Sealed{})
				require.ErrorIs(t, err, projects.ErrSealedInvalid)
			})

			t.Run("PROJ-059 appended bytes fail with a typed error", func(t *testing.T) {
				_, err := openEncoded(t.Context(), sealer, sealScope, append(bytes.Clone(encoded), 0))
				require.ErrorIs(t, err, projects.ErrSealedInvalid)
			})
		})
	}
}

func FuzzOpenSealed(f *testing.F) {
	sealer := projects.NewSealer(newLocalKeys(f), projects.WithSealLogger(slog.New(slog.DiscardHandler)))
	plain := []byte("PROJ-059 fuzz plaintext")
	sealed, err := sealer.Seal(f.Context(), sealScope, plain)
	require.NoError(f, err)
	encoded, err := sealed.MarshalBinary()
	require.NoError(f, err)

	f.Add(encoded)
	f.Add([]byte{})
	f.Add(encoded[:4])
	f.Add(encoded[:len(encoded)-1])
	f.Add(append(bytes.Clone(encoded), 0))

	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := openEncoded(t.Context(), sealer, sealScope, data)
		if err != nil {
			require.True(t, isTypedSealError(err), "untyped error: %v", err)
			require.Nil(t, got)
			return
		}
		// The only bytes that open are the ones that were sealed.
		require.Equal(t, encoded, data)
		require.Equal(t, plain, got)
	})
}

func TestSealKeyStoreFailures(t *testing.T) {
	t.Parallel()

	for name, cause := range map[string]error{
		"down":          crypto.ErrKeyStoreUnavailable,
		"throttled":     crypto.ErrKeyStoreThrottled,
		"timed out":     crypto.ErrKeyStoreTimeout,
		"disabled":      crypto.ErrKeyDisabled,
		"deleted":       crypto.ErrKeyDeleted,
		"access denied": crypto.ErrKeyAccessDenied,
	} {
		t.Run("PROJ-061 a key store that is "+name+" stores nothing", func(t *testing.T) {
			t.Parallel()
			keys := &scriptedKeys{KeyProvider: newLocalKeys(t), fail: []error{cause, cause, cause, cause}}
			sealer := projects.NewSealer(keys, fastRetry())

			sealed, err := sealer.Seal(t.Context(), sealScope, []byte("v"))

			require.ErrorIs(t, err, projects.ErrSealUnavailable)
			require.ErrorIs(t, err, cause)
			assert.Equal(t, projects.Sealed{}, sealed)
		})
	}

	t.Run("PROJ-061 throttling is retried with backoff until it clears", func(t *testing.T) {
		t.Parallel()
		keys := &scriptedKeys{
			KeyProvider: newLocalKeys(t),
			fail:        []error{crypto.ErrKeyStoreThrottled, crypto.ErrKeyStoreThrottled},
		}
		sealer := projects.NewSealer(keys, projects.WithKeyRetry(3, 20*time.Millisecond, 200*time.Millisecond))
		start := time.Now()

		_, err := sealer.Seal(t.Context(), sealScope, []byte("v"))

		require.NoError(t, err)
		assert.Equal(t, 3, keys.callCount())
		// Two waits of 20 ms and 40 ms, less 20 percent jitter.
		assert.GreaterOrEqual(t, time.Since(start), 48*time.Millisecond)
	})

	t.Run("PROJ-061 throttling fails after the last attempt", func(t *testing.T) {
		t.Parallel()
		throttled := crypto.ErrKeyStoreThrottled
		keys := &scriptedKeys{KeyProvider: newLocalKeys(t), fail: []error{throttled, throttled, throttled, throttled}}
		sealer := projects.NewSealer(keys, fastRetry())

		_, err := sealer.Seal(t.Context(), sealScope, []byte("v"))

		require.ErrorIs(t, err, projects.ErrSealUnavailable)
		require.ErrorIs(t, err, throttled)
		assert.Equal(t, 3, keys.callCount())
	})

	t.Run("PROJ-061 a disabled key is not retried", func(t *testing.T) {
		t.Parallel()
		keys := &scriptedKeys{KeyProvider: newLocalKeys(t), fail: []error{crypto.ErrKeyDisabled}}
		sealer := projects.NewSealer(keys, fastRetry())

		_, err := sealer.Seal(t.Context(), sealScope, []byte("v"))

		require.ErrorIs(t, err, crypto.ErrKeyDisabled)
		assert.Equal(t, 1, keys.callCount())
	})

	t.Run("PROJ-061 a slow key store is cut off at the call timeout", func(t *testing.T) {
		t.Parallel()
		keys := &scriptedKeys{KeyProvider: newLocalKeys(t), block: true}
		sealer := projects.NewSealer(keys, fastRetry(), projects.WithKeyCallTimeout(20*time.Millisecond))

		_, err := sealer.Seal(t.Context(), sealScope, []byte("v"))

		require.ErrorIs(t, err, projects.ErrSealUnavailable)
		require.ErrorIs(t, err, crypto.ErrKeyStoreTimeout)
		assert.Equal(t, 1, keys.callCount())
	})

	t.Run("PROJ-062 a failed open returns no data", func(t *testing.T) {
		t.Parallel()
		keys := &scriptedKeys{KeyProvider: newLocalKeys(t)}
		sealer := projects.NewSealer(keys, fastRetry())
		sealed, err := sealer.Seal(t.Context(), sealScope, []byte("v"))
		require.NoError(t, err)
		down := crypto.ErrKeyStoreUnavailable
		keys.fail = []error{down, down, down}

		got, err := sealer.Open(t.Context(), sealScope, sealed)

		require.ErrorIs(t, err, projects.ErrOpenUnavailable)
		require.ErrorIs(t, err, down)
		assert.Nil(t, got)
	})
}

func TestNewKeyProvider(t *testing.T) {
	t.Parallel()
	key := crypto.NewSecretString("0123456789abcdef0123456789abcdef")

	t.Run("PROJ-063 the local kind builds a provider from the application key", func(t *testing.T) {
		t.Parallel()
		provider, err := projects.NewKeyProvider(t.Context(), projects.KeyProviderConfig{
			Kind:     crypto.LocalKeyProviderName,
			LocalKey: key,
		})

		require.NoError(t, err)
		assert.Equal(t, crypto.LocalKeyProviderName, provider.Name())
	})

	t.Run("PROJ-063 a deployment that requires KMS refuses the local key", func(t *testing.T) {
		t.Parallel()
		provider, err := projects.NewKeyProvider(t.Context(), projects.KeyProviderConfig{
			Kind:       crypto.LocalKeyProviderName,
			RequireKMS: true,
			LocalKey:   key,
		})

		require.ErrorIs(t, err, projects.ErrKMSRequired)
		assert.Nil(t, provider)
	})

	t.Run("PROJ-063 an unknown kind and a missing local key are refused", func(t *testing.T) {
		t.Parallel()
		_, err := projects.NewKeyProvider(t.Context(), projects.KeyProviderConfig{Kind: "vault", LocalKey: key})
		require.ErrorIs(t, err, projects.ErrUnknownKeyProvider)

		_, err = projects.NewKeyProvider(t.Context(), projects.KeyProviderConfig{Kind: crypto.LocalKeyProviderName})
		require.ErrorIs(t, err, crypto.ErrInvalidLocalKey)
	})
}

// TestSealingLeaksNothing is serial: it installs a global tracer provider.
func TestSealingLeaksNothing(t *testing.T) {
	const canary = "canary-plaintext-7f3a9c51e04b"
	recorder := tracetest.NewSpanRecorder()
	tracing := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(tracing)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	fake := kmsfake.New()
	t.Cleanup(fake.Close)
	arn := fake.CreateKey()
	keys, err := crypto.NewKMSKeyProvider(fake.Client(), crypto.KMSKeys{Default: arn})
	require.NoError(t, err)
	var logged bytes.Buffer
	sealer := projects.NewSealer(keys, fastRetry(), projects.WithSealLogger(slog.New(slog.NewJSONHandler(&logged, nil))))

	sealed, err := sealer.Seal(t.Context(), sealScope, []byte(canary))
	require.NoError(t, err)
	fake.EchoRequestInErrors()
	fake.Delete(arn)
	_, sealErr := sealer.Seal(t.Context(), sealScope, []byte(canary))
	require.Error(t, sealErr)
	_, openErr := sealer.Open(t.Context(), sealScope, sealed)
	require.Error(t, openErr)

	output := logged.String() + sealErr.Error() + openErr.Error()
	for _, span := range recorder.Ended() {
		output += fmt.Sprintf("%v %v %v", span.Attributes(), span.Events(), span.Status())
	}
	t.Run("CRY-035 logs, errors and spans never hold the plaintext or the envelope", func(t *testing.T) {
		require.NotEmpty(t, recorder.Ended())
		assert.NotContains(t, output, canary)
		assert.NotContains(t, output, string(sealed.WrappedKey))
		assert.NotContains(t, output, "CiphertextBlob")
	})
}
