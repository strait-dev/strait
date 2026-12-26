// Package projects owns the things that belong to a project and its
// environments. Today that is sealing: envelope encryption of their secret
// values.
package projects

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/crypto"
)

// Scope is the project and environment a sealed value belongs to.
type Scope = crypto.KeyScope

// Typed failures of sealing. Errors from Seal and Open also match the
// crypto.ErrKey sentinel that caused them.
var (
	// ErrSealUnavailable means the key store could not give a data key. Nothing
	// was sealed.
	ErrSealUnavailable = errors.New("projects: sealing is unavailable")
	// ErrOpenUnavailable means the key store could not unwrap the data key. The
	// value stays sealed; there is no fallback.
	ErrOpenUnavailable = errors.New("projects: opening is unavailable")
	// ErrSealedInvalid means the envelope is malformed, was changed, or belongs
	// to another project or environment.
	ErrSealedInvalid = errors.New("projects: sealed value is invalid")
	// ErrSealedByOtherProvider means the value was sealed by a key provider other
	// than the configured one.
	ErrSealedByOtherProvider = errors.New("projects: value was sealed by another key provider")
	// ErrKeyVersionUnavailable means the key version that sealed the value is
	// gone. Errors that match it also match ErrOpenUnavailable.
	ErrKeyVersionUnavailable = crypto.ErrKeyVersionUnavailable
)

const (
	defaultKeyCallTimeout = 3 * time.Second
	defaultKeyAttempts    = 4
	defaultKeyBackoff     = 100 * time.Millisecond
	defaultKeyBackoffMax  = time.Second
	keyBackoffJitter      = 0.2
)

// maxConcurrentUnwraps bounds the key store calls one OpenAll has in flight.
const maxConcurrentUnwraps = 8

// instrumentationName labels the package's spans and metrics.
const instrumentationName = "strait/projects"

// Sealer seals and opens values with one data key per value. It is safe for
// concurrent use.
type Sealer struct {
	keys        crypto.KeyProvider
	logger      *slog.Logger
	callTimeout time.Duration
	attempts    int
	backoff     time.Duration
	backoffMax  time.Duration
}

// SealerOption configures a Sealer.
type SealerOption func(*Sealer)

// WithKeyCallTimeout bounds each call to the key store.
func WithKeyCallTimeout(d time.Duration) SealerOption {
	return func(s *Sealer) { s.callTimeout = d }
}

// WithKeyRetry sets how often a throttled or unavailable key store is tried and
// the exponential backoff between tries. backoffMax must exceed backoff.
func WithKeyRetry(attempts int, backoff, backoffMax time.Duration) SealerOption {
	return func(s *Sealer) { s.attempts, s.backoff, s.backoffMax = attempts, backoff, backoffMax }
}

// WithSealLogger sets the logger for key store alerts.
func WithSealLogger(logger *slog.Logger) SealerOption {
	return func(s *Sealer) { s.logger = logger }
}

// NewSealer returns a Sealer over keys.
func NewSealer(keys crypto.KeyProvider, opts ...SealerOption) *Sealer {
	s := &Sealer{
		keys:        keys,
		logger:      slog.Default(),
		callTimeout: defaultKeyCallTimeout,
		attempts:    defaultKeyAttempts,
		backoff:     defaultKeyBackoff,
		backoffMax:  defaultKeyBackoffMax,
	}
	for _, opt := range opts {
		opt(s)
	}
	// The alert rule reads an increase, so the series has to exist at zero.
	sealMetrics().versionUnavailable.Add(context.Background(), 0)
	return s
}

// Seal encrypts plain for scope under a new data key. The caller stores the
// result of MarshalBinary and nothing else. On error nothing is returned to
// store.
func (s *Sealer) Seal(ctx context.Context, scope Scope, plain []byte) (Sealed, error) {
	ctx, span := otel.Tracer(instrumentationName).Start(ctx, "projects.Seal", s.spanAttributes())
	defer span.End()

	sealed, err := s.seal(ctx, scope, plain)
	if err != nil {
		recordSealError(span, err)
		return Sealed{}, err
	}
	return sealed, nil
}

// Open decrypts sealed for scope. It never returns data on error.
func (s *Sealer) Open(ctx context.Context, scope Scope, sealed Sealed) ([]byte, error) {
	ctx, span := otel.Tracer(instrumentationName).Start(ctx, "projects.Open", s.spanAttributes())
	defer span.End()

	plain, err := s.open(ctx, scope, sealed)
	if err != nil {
		recordSealError(span, err)
		return nil, err
	}
	return plain, nil
}

// OpenAll decrypts values of one scope and returns them in order. It returns all
// of them or none; a failure of one value is a *crypto.BatchError naming it.
//
// Every value has its own data key. A provider that unwraps in batches is asked
// once; any other gets one call per value, a few at a time.
func (s *Sealer) OpenAll(ctx context.Context, scope Scope, sealed []Sealed) ([][]byte, error) {
	if len(sealed) == 0 {
		return nil, nil
	}
	ctx, span := otel.Tracer(instrumentationName).Start(ctx, "projects.OpenAll", s.spanAttributes())
	defer span.End()

	plains, err := s.openAll(ctx, scope, sealed)
	if err != nil {
		recordSealError(span, err)
		return nil, err
	}
	return plains, nil
}

func (s *Sealer) seal(ctx context.Context, scope Scope, plain []byte) (Sealed, error) {
	if err := scope.Validate(); err != nil {
		return Sealed{}, fmt.Errorf("seal: %w", err)
	}
	dataKey, err := callKeyStore(ctx, s, func(ctx context.Context) (crypto.DataKey, error) {
		return s.keys.NewDataKey(ctx, scope)
	})
	if err != nil {
		return Sealed{}, fmt.Errorf("%w: %w", ErrSealUnavailable, err)
	}
	defer dataKey.Plaintext.Destroy()

	aead, err := dataCipher(dataKey.Plaintext)
	if err != nil {
		return Sealed{}, fmt.Errorf("%w: %w", ErrSealUnavailable, err)
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return Sealed{}, fmt.Errorf("%w: nonce: %w", ErrSealUnavailable, err)
	}
	sealed := Sealed{
		Provider:   dataKey.Wrapped.Provider,
		KeyID:      dataKey.Wrapped.KeyID,
		KeyVersion: dataKey.Wrapped.KeyVersion,
		WrappedKey: dataKey.Wrapped.Blob,
		Nonce:      nonce,
	}
	sealed.Ciphertext = aead.Seal(nil, nonce, plain, sealed.binding(scope))
	if err := sealed.validate(); err != nil {
		return Sealed{}, fmt.Errorf("%w: %w", ErrSealUnavailable, err)
	}
	return sealed, nil
}

func (s *Sealer) open(ctx context.Context, scope Scope, sealed Sealed) ([]byte, error) {
	if err := scope.Validate(); err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	wrapped, err := s.wrappedKey(sealed)
	if err != nil {
		return nil, err
	}
	dataKey, err := callKeyStore(ctx, s, func(ctx context.Context) (crypto.Secret, error) {
		return s.keys.UnwrapDataKey(ctx, scope, wrapped)
	})
	if err != nil {
		return nil, s.unwrapError(ctx, scope, sealed, err)
	}
	defer dataKey.Destroy()
	return decrypt(scope, sealed, dataKey)
}

func (s *Sealer) openAll(ctx context.Context, scope Scope, sealed []Sealed) ([][]byte, error) {
	if err := scope.Validate(); err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	wrapped := make([]crypto.WrappedKey, len(sealed))
	for i := range sealed {
		key, err := s.wrappedKey(sealed[i])
		if err != nil {
			return nil, &crypto.BatchError{Index: i, Err: err}
		}
		wrapped[i] = key
	}
	dataKeys, err := s.unwrapAll(ctx, scope, wrapped)
	if err != nil {
		if failed, ok := errors.AsType[*crypto.BatchError](err); ok {
			return nil, &crypto.BatchError{
				Index: failed.Index,
				Err:   s.unwrapError(ctx, scope, sealed[failed.Index], failed.Err),
			}
		}
		return nil, fmt.Errorf("%w: %w", ErrOpenUnavailable, err)
	}
	defer destroyKeys(dataKeys)

	plains := make([][]byte, len(sealed))
	for i := range sealed {
		plain, err := decrypt(scope, sealed[i], dataKeys[i])
		if err != nil {
			for _, opened := range plains[:i] {
				clear(opened)
			}
			return nil, &crypto.BatchError{Index: i, Err: err}
		}
		plains[i] = plain
	}
	return plains, nil
}

// unwrapAll returns the data key of every wrapped key of one scope, or none. A
// failure of one key is a *crypto.BatchError naming it; the first failure
// cancels the calls still in flight.
func (s *Sealer) unwrapAll(ctx context.Context, scope Scope, wrapped []crypto.WrappedKey) ([]crypto.Secret, error) {
	batch, together := s.keys.(crypto.BatchKeyProvider)
	s.recordOpenBatch(ctx, len(wrapped), together)
	if together {
		keys, err := callKeyStore(ctx, s, func(ctx context.Context) ([]crypto.Secret, error) {
			return batch.UnwrapDataKeys(ctx, scope, wrapped)
		})
		if err == nil && len(keys) != len(wrapped) {
			destroyKeys(keys)
			return nil, fmt.Errorf("%w: %d data keys for %d wrapped keys",
				crypto.ErrKeyStoreUnavailable, len(keys), len(wrapped))
		}
		return keys, err
	}

	keys := make([]crypto.Secret, len(wrapped))
	err := tick.ForEachIndex(ctx, maxConcurrentUnwraps, "unwrap data key", len(wrapped), func(ctx context.Context, i int) error {
		key, err := callKeyStore(ctx, s, func(ctx context.Context) (crypto.Secret, error) {
			return s.keys.UnwrapDataKey(ctx, scope, wrapped[i])
		})
		if err != nil {
			return &crypto.BatchError{Index: i, Err: err}
		}
		keys[i] = key
		return nil
	})
	if err != nil {
		destroyKeys(keys)
		if panicked, ok := errors.AsType[*tick.PanicError](err); ok {
			panic(panicked) // the caller recovers the panic of a key store, not this package
		}
		return nil, err
	}
	return keys, nil
}

// wrappedKey checks that sealed can be opened here and returns its wrapped data
// key.
func (s *Sealer) wrappedKey(sealed Sealed) (crypto.WrappedKey, error) {
	if err := sealed.validate(); err != nil {
		return crypto.WrappedKey{}, err
	}
	if sealed.Provider != s.keys.Name() {
		return crypto.WrappedKey{}, ErrSealedByOtherProvider
	}
	return crypto.WrappedKey{
		Provider:   sealed.Provider,
		KeyID:      sealed.KeyID,
		KeyVersion: sealed.KeyVersion,
		Blob:       sealed.WrappedKey,
	}, nil
}

// unwrapError turns a key store failure into the outcome of opening sealed, and
// raises the alert for a key version that is gone.
func (s *Sealer) unwrapError(ctx context.Context, scope Scope, sealed Sealed, err error) error {
	switch {
	case errors.Is(err, crypto.ErrWrappedKeyInvalid):
		return fmt.Errorf("%w: %w", ErrSealedInvalid, err)
	case errors.Is(err, crypto.ErrKeyVersionUnavailable):
		s.alertKeyVersionUnavailable(ctx, scope, sealed)
	}
	return fmt.Errorf("%w: %w", ErrOpenUnavailable, err)
}

func decrypt(scope Scope, sealed Sealed, dataKey crypto.Secret) ([]byte, error) {
	aead, err := dataCipher(dataKey)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrOpenUnavailable, err)
	}
	plain, err := aead.Open(nil, sealed.Nonce, sealed.Ciphertext, sealed.binding(scope))
	if err != nil {
		return nil, fmt.Errorf("%w: ciphertext does not authenticate", ErrSealedInvalid)
	}
	return plain, nil
}

func destroyKeys(keys []crypto.Secret) {
	for _, key := range keys {
		key.Destroy()
	}
}

// alertKeyVersionUnavailable raises the operator alert: values sealed with that
// version stay unreadable until the key is restored.
func (s *Sealer) alertKeyVersionUnavailable(ctx context.Context, scope Scope, sealed Sealed) {
	sealMetrics().versionUnavailable.Add(ctx, 1)
	s.logger.ErrorContext(ctx, "key version unavailable; values sealed with it cannot be opened",
		"key_provider", sealed.Provider,
		"key_id", sealed.KeyID,
		"key_version", sealed.KeyVersion,
		"project_id", scope.ProjectID,
		"environment_id", scope.EnvironmentID,
	)
}

// callKeyStore runs one key store operation with a deadline per attempt and
// backoff for failures that can pass. It returns the error of the last attempt,
// or the end of ctx if that came while it waited for the next one.
func callKeyStore[T any](ctx context.Context, s *Sealer, op func(context.Context) (T, error)) (T, error) {
	var last error
	val, err := guard.Retry(guard.RetryPolicy{
		Attempts: max(s.attempts, 1),
		Backoff:  tick.Backoff{Min: time.Millisecond}, // required, but keyRetryDelay gives every wait
		Delay:    func(attempt int, _ error) time.Duration { return s.keyRetryDelay(attempt) },
		RetryIf: func(err error) bool {
			return errors.Is(err, crypto.ErrKeyStoreThrottled) || errors.Is(err, crypto.ErrKeyStoreUnavailable)
		},
	}, guard.Timeout(s.callTimeout, func(ctx context.Context) (T, error) {
		val, err := op(ctx)
		last = err
		return val, err
	}))(ctx)
	switch {
	case err == nil:
		return val, nil
	case ctx.Err() != nil:
		return val, ctx.Err()
	default:
		return val, last
	}
}

// keyRetryDelay is the wait after attempt calls. It doubles up to the maximum,
// and the jitter around that keeps many callers from coming back together.
func (s *Sealer) keyRetryDelay(attempt int) time.Duration {
	base := min(float64(s.backoff)*math.Pow(2, float64(attempt-1)), float64(s.backoffMax))
	spread := 1 + (2*mathrand.Float64()-1)*keyBackoffJitter //nolint:gosec // jitter, not a secret
	return time.Duration(base * spread)
}

func dataCipher(dataKey crypto.Secret) (cipher.AEAD, error) {
	raw := dataKey.Reveal()
	defer clear(raw)
	if len(raw) != crypto.DataKeySize {
		return nil, fmt.Errorf("data key has %d bytes", len(raw))
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, fmt.Errorf("data cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("data cipher mode: %w", err)
	}
	return aead, nil
}

// spanAttributes carries only the provider name: ids and values stay out of
// traces.
func (s *Sealer) spanAttributes() trace.SpanStartOption {
	return trace.WithAttributes(attribute.String("strait.key_provider", s.keys.Name()))
}

func recordSealError(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// recordOpenBatch measures the size of a batch and whether the key store takes it
// in one call or is asked for every data key.
func (s *Sealer) recordOpenBatch(ctx context.Context, values int, together bool) {
	unwrap := "each"
	if together {
		unwrap = "together"
	}
	sealMetrics().openBatchValues.Record(ctx, int64(values), metric.WithAttributes(
		attribute.String("key_provider", s.keys.Name()),
		attribute.String("unwrap", unwrap),
	))
}

type sealInstruments struct {
	versionUnavailable metric.Int64Counter
	openBatchValues    metric.Int64Histogram
}

var sealMetrics = sync.OnceValue(func() sealInstruments {
	meter := otel.Meter(instrumentationName)
	versionUnavailable, _ := meter.Int64Counter("strait_seal_key_version_unavailable_total",
		metric.WithDescription("Sealed values that could not be opened because their key version is gone"))
	openBatchValues, _ := meter.Int64Histogram("strait_seal_open_batch_items",
		metric.WithDescription("Sealed values opened by one batch"),
		metric.WithExplicitBucketBoundaries(1, 2, 5, 10, 20, 50, 100))
	return sealInstruments{versionUnavailable: versionUnavailable, openBatchValues: openBatchValues}
})
