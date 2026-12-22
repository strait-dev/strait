package projects_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"strait/internal/crypto"
	"strait/internal/crypto/keyprovidertest"
	"strait/internal/crypto/kmsfake"
	"strait/internal/projects"
)

var sealScope = projects.Scope{ProjectID: "project-a", EnvironmentID: "environment-a"}

// sealMetricReader installs the one meter provider of this test binary: the
// package's instruments bind to the first provider that is set.
var sealMetricReader = sync.OnceValue(func() sdkmetric.Reader {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	return reader
})

// openBatches returns how many batches of one kind were opened and how many
// values they held.
func openBatches(t *testing.T, reader sdkmetric.Reader, provider, unwrap string) (batches uint64, values int64) {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	want := attribute.NewSet(attribute.String("key_provider", provider), attribute.String("unwrap", unwrap))
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "strait_seal_open_batch_items" {
				continue
			}
			histogram, ok := m.Data.(metricdata.Histogram[int64])
			require.True(t, ok)
			for _, point := range histogram.DataPoints {
				if point.Attributes.Equals(&want) {
					batches += point.Count
					values += point.Sum
				}
			}
		}
	}
	return batches, values
}

// TestSealerOpenAllIsMeasured pins PROJ-056: every batch records how many values
// it opened and whether the key store took them in one call or one at a time. It
// is serial because it installs the meter provider and reads totals; its subtests
// read different series, so they run together.
//
//nolint:paralleltest,tparallel // the totals it compares are shared with every test that opens a batch
func TestSealerOpenAllIsMeasured(t *testing.T) {
	reader := sealMetricReader()
	fake := kmsfake.New()
	t.Cleanup(fake.Close)
	kms, err := crypto.NewKMSKeyProvider(fake.Client(), fake.CreateKey())
	require.NoError(t, err)

	for _, tt := range []struct {
		unwrap string
		keys   crypto.KeyProvider
	}{
		{unwrap: "together", keys: newLocalKeys(t)},
		{unwrap: "each", keys: kms},
	} {
		t.Run("PROJ-056 unwrapped "+tt.unwrap, func(t *testing.T) {
			t.Parallel()

			_, sealed := sealMany(t, tt.keys, 3)
			batches, values := openBatches(t, reader, tt.keys.Name(), tt.unwrap)

			_, err := projects.NewSealer(tt.keys).OpenAll(t.Context(), sealScope, sealed)
			require.NoError(t, err)

			batchesAfter, valuesAfter := openBatches(t, reader, tt.keys.Name(), tt.unwrap)
			assert.Equal(t, batches+1, batchesAfter)
			assert.Equal(t, values+3, valuesAfter)
		})
	}
}

// scriptedKeys wraps a provider and fails its next calls with queued errors.
type scriptedKeys struct {
	crypto.KeyProvider

	mu    sync.Mutex
	fail  []error
	block bool
	calls int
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
				t.Parallel()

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
				t.Parallel()

				for n := range encoded {
					got, err := openEncoded(t.Context(), sealer, sealScope, encoded[:n])
					require.Error(t, err, "length %d", n)
					require.True(t, isTypedSealError(err), "length %d: %v", n, err)
					require.Nil(t, got, "length %d", n)
				}
				_, err := sealer.Open(t.Context(), sealScope, projects.Sealed{})
				require.ErrorIs(t, err, projects.ErrSealedInvalid)
			})

			t.Run("PROJ-059 appended bytes fail with a typed error", func(t *testing.T) {
				t.Parallel()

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
		// Only a sealed value opens, and it has one encoding. The bytes are not compared with
		// encoded: each fuzz worker seals its own value with its own nonce.
		require.Equal(t, plain, got)
		opened, err := projects.ParseSealed(data)
		require.NoError(t, err)
		again, err := opened.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, again, data)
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

// batchCountingKeys counts how the local provider is asked to unwrap.
type batchCountingKeys struct {
	*crypto.LocalKeyProvider

	batches, singles atomic.Int32
}

func (b *batchCountingKeys) UnwrapDataKey(ctx context.Context, scope crypto.KeyScope, w crypto.WrappedKey) (crypto.Secret, error) {
	b.singles.Add(1)
	return b.LocalKeyProvider.UnwrapDataKey(ctx, scope, w)
}

func (b *batchCountingKeys) UnwrapDataKeys(ctx context.Context, scope crypto.KeyScope, w []crypto.WrappedKey) ([]crypto.Secret, error) {
	b.batches.Add(1)
	return b.LocalKeyProvider.UnwrapDataKeys(ctx, scope, w)
}

// unwrapFunc is a provider without a batch form whose unwraps run unwrap.
type unwrapFunc struct {
	crypto.KeyProvider

	unwrap func(context.Context, crypto.KeyScope, crypto.WrappedKey) (crypto.Secret, error)
}

func (u unwrapFunc) UnwrapDataKey(ctx context.Context, scope crypto.KeyScope, w crypto.WrappedKey) (crypto.Secret, error) {
	return u.unwrap(ctx, scope, w)
}

func sealMany(t *testing.T, keys crypto.KeyProvider, n int) ([][]byte, []projects.Sealed) {
	t.Helper()
	sealer := projects.NewSealer(keys, fastRetry())
	plains := make([][]byte, n)
	sealed := make([]projects.Sealed, n)
	for i := range n {
		plains[i] = fmt.Appendf(nil, "value %d", i)
		var err error
		sealed[i], err = sealer.Seal(t.Context(), sealScope, plains[i])
		require.NoError(t, err)
	}
	return plains, sealed
}

func assertFailedAt(t *testing.T, err error, index int) {
	t.Helper()
	var failed *crypto.BatchError
	require.ErrorAs(t, err, &failed)
	assert.Equal(t, index, failed.Index)
}

func TestSealerOpenAll(t *testing.T) {
	t.Parallel()

	t.Run("PROJ-056 a batching provider is asked once for all values", func(t *testing.T) {
		t.Parallel()
		keys := &batchCountingKeys{LocalKeyProvider: newLocalKeys(t)}
		plains, sealed := sealMany(t, keys, 20)

		got, err := projects.NewSealer(keys).OpenAll(t.Context(), sealScope, sealed)

		require.NoError(t, err)
		assert.Equal(t, plains, got)
		assert.Equal(t, int32(1), keys.batches.Load())
		assert.Zero(t, keys.singles.Load())
	})

	t.Run("PROJ-058 a provider without a batch form unwraps the data key of every value", func(t *testing.T) {
		t.Parallel()
		fake := kmsfake.New()
		t.Cleanup(fake.Close)
		keys, err := crypto.NewKMSKeyProvider(fake.Client(), fake.CreateKey())
		require.NoError(t, err)
		plains, sealed := sealMany(t, keys, 20)
		before := len(fake.Requests())

		got, err := projects.NewSealer(keys).OpenAll(t.Context(), sealScope, sealed)

		require.NoError(t, err)
		assert.Equal(t, plains, got)
		assert.Len(t, fake.Requests()[before:], len(sealed))
	})

	t.Run("PROJ-056 no values need no key store call", func(t *testing.T) {
		t.Parallel()
		keys := &batchCountingKeys{LocalKeyProvider: newLocalKeys(t)}

		got, err := projects.NewSealer(keys).OpenAll(t.Context(), sealScope, nil)

		require.NoError(t, err)
		assert.Empty(t, got)
		assert.Zero(t, keys.batches.Load())
	})

	for name, keys := range map[string]crypto.KeyProvider{
		"batching": newLocalKeys(t),
		// The embedded interface hides the batch form of the local provider.
		"one by one": &scriptedKeys{KeyProvider: newLocalKeys(t)},
	} {
		t.Run("PROJ-059 one damaged value fails the whole batch and is named, "+name, func(t *testing.T) {
			t.Parallel()
			for damage, apply := range map[string]func(*projects.Sealed){
				"ciphertext":  func(s *projects.Sealed) { s.Ciphertext[0] ^= 0x01 },
				"wrapped key": func(s *projects.Sealed) { s.WrappedKey[len(s.WrappedKey)-1] ^= 0x01 },
			} {
				_, sealed := sealMany(t, newLocalKeys(t), 5)
				apply(&sealed[3])

				got, err := projects.NewSealer(keys).OpenAll(t.Context(), sealScope, sealed)

				require.ErrorIs(t, err, projects.ErrSealedInvalid, damage)
				assertFailedAt(t, err, 3)
				assert.Nil(t, got, damage)
			}
		})

		t.Run("PROJ-060 values of another environment do not open, "+name, func(t *testing.T) {
			t.Parallel()
			_, sealed := sealMany(t, newLocalKeys(t), 3)
			other := projects.Scope{ProjectID: sealScope.ProjectID, EnvironmentID: "environment-b"}

			got, err := projects.NewSealer(keys).OpenAll(t.Context(), other, sealed)

			require.ErrorIs(t, err, projects.ErrSealedInvalid)
			assert.Nil(t, got)
		})
	}

	t.Run("PROJ-072 a value another provider sealed is named without a key call", func(t *testing.T) {
		t.Parallel()
		keys := &batchCountingKeys{LocalKeyProvider: newLocalKeys(t)}
		_, sealed := sealMany(t, keys, 3)
		sealed[1].Provider = crypto.KMSKeyProviderName

		got, err := projects.NewSealer(keys).OpenAll(t.Context(), sealScope, sealed)

		require.ErrorIs(t, err, projects.ErrSealedByOtherProvider)
		assertFailedAt(t, err, 1)
		assert.Nil(t, got)
		assert.Zero(t, keys.batches.Load())
	})

	t.Run("PROJ-061 a throttled unwrap in a batch is retried", func(t *testing.T) {
		t.Parallel()
		keys := &scriptedKeys{KeyProvider: newLocalKeys(t)}
		plains, sealed := sealMany(t, keys, 4)
		keys.fail = []error{crypto.ErrKeyStoreThrottled, crypto.ErrKeyStoreThrottled}

		got, err := projects.NewSealer(keys, fastRetry()).OpenAll(t.Context(), sealScope, sealed)

		require.NoError(t, err)
		assert.Equal(t, plains, got)
	})

	t.Run("PROJ-069 a removed key version is named and alerts once", func(t *testing.T) {
		t.Parallel()
		for name, wrap := range map[string]func(*crypto.LocalKeyProvider) crypto.KeyProvider{
			"batching":   func(keys *crypto.LocalKeyProvider) crypto.KeyProvider { return keys },
			"one by one": func(keys *crypto.LocalKeyProvider) crypto.KeyProvider { return &scriptedKeys{KeyProvider: keys} },
		} {
			_, old := sealMany(t, newLocalKeys(t), 6)
			current, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("fedcba9876543210fedcba9876543210"))
			require.NoError(t, err)
			var logged bytes.Buffer
			sealer := projects.NewSealer(wrap(current), projects.WithSealLogger(slog.New(slog.NewJSONHandler(&logged, nil))))

			got, err := sealer.OpenAll(t.Context(), sealScope, old)

			require.ErrorIs(t, err, projects.ErrKeyVersionUnavailable, name)
			require.ErrorIs(t, err, projects.ErrOpenUnavailable, name)
			assert.Nil(t, got, name)
			assert.Equal(t, 1, strings.Count(logged.String(), "key version unavailable;"), name)
		}
	})

	t.Run("PROJ-062 the first failure ends the calls still in flight", func(t *testing.T) {
		t.Parallel()
		_, sealed := sealMany(t, newLocalKeys(t), 30)
		var inFlight, most atomic.Int32
		broken := sealed[0].WrappedKey
		keys := unwrapFunc{
			KeyProvider: newLocalKeys(t),
			unwrap: func(ctx context.Context, _ crypto.KeyScope, w crypto.WrappedKey) (crypto.Secret, error) {
				running := inFlight.Add(1)
				defer inFlight.Add(-1)
				for {
					seen := most.Load()
					if running <= seen || most.CompareAndSwap(seen, running) {
						break
					}
				}
				if bytes.Equal(w.Blob, broken) {
					// It fails only once every call that may run beside it does.
					for most.Load() < 8 && ctx.Err() == nil {
						time.Sleep(time.Millisecond)
					}
					// Time for a call too many to show itself.
					time.Sleep(20 * time.Millisecond)
					return crypto.Secret{}, crypto.ErrKeyDisabled
				}
				<-ctx.Done()
				return crypto.Secret{}, ctx.Err()
			},
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		started := time.Now()

		got, err := projects.NewSealer(keys, projects.WithKeyCallTimeout(time.Minute)).OpenAll(ctx, sealScope, sealed)

		require.ErrorIs(t, err, crypto.ErrKeyDisabled)
		assertFailedAt(t, err, 0)
		assert.Nil(t, got)
		assert.Less(t, time.Since(started), 10*time.Second)
		assert.Equal(t, int32(8), most.Load(), "calls in flight at once")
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
//
//nolint:paralleltest // replaces the global tracer provider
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
	keys, err := crypto.NewKMSKeyProvider(fake.Client(), arn)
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
	_, batchErr := sealer.OpenAll(t.Context(), sealScope, []projects.Sealed{sealed, sealed})
	require.Error(t, batchErr)

	output := logged.String() + sealErr.Error() + openErr.Error() + batchErr.Error()
	var spanText strings.Builder
	for _, span := range recorder.Ended() {
		fmt.Fprintf(&spanText, "%v %v %v", span.Attributes(), span.Events(), span.Status())
	}
	output += spanText.String()
	t.Run("CRY-035 logs, errors and spans never hold the plaintext or the envelope", func(t *testing.T) {
		require.NotEmpty(t, recorder.Ended())
		assert.NotContains(t, output, canary)
		assert.NotContains(t, output, string(sealed.WrappedKey))
		assert.NotContains(t, output, "CiphertextBlob")
	})
}
