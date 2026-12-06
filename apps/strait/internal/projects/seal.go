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
	"sync"
	"time"

	"strait/internal/crypto"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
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
	if err := sealed.validate(); err != nil {
		return nil, err
	}
	if sealed.Provider != s.keys.Name() {
		return nil, ErrSealedByOtherProvider
	}
	dataKey, err := callKeyStore(ctx, s, func(ctx context.Context) (crypto.Secret, error) {
		return s.keys.UnwrapDataKey(ctx, scope, crypto.WrappedKey{
			Provider:   sealed.Provider,
			KeyID:      sealed.KeyID,
			KeyVersion: sealed.KeyVersion,
			Blob:       sealed.WrappedKey,
		})
	})
	switch {
	case err == nil:
	case errors.Is(err, crypto.ErrWrappedKeyInvalid):
		return nil, fmt.Errorf("%w: %w", ErrSealedInvalid, err)
	case errors.Is(err, crypto.ErrKeyVersionUnavailable):
		s.alertKeyVersionUnavailable(ctx, scope, sealed)
		return nil, fmt.Errorf("%w: %w", ErrOpenUnavailable, err)
	default:
		return nil, fmt.Errorf("%w: %w", ErrOpenUnavailable, err)
	}
	defer dataKey.Destroy()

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
// backoff for failures that can pass.
func callKeyStore[T any](ctx context.Context, s *Sealer, op func(context.Context) (T, error)) (T, error) {
	policy := retrypolicy.NewBuilder[T]().
		HandleIf(func(_ T, err error) bool {
			return errors.Is(err, crypto.ErrKeyStoreThrottled) || errors.Is(err, crypto.ErrKeyStoreUnavailable)
		}).
		WithMaxAttempts(s.attempts).
		WithBackoff(s.backoff, s.backoffMax).
		WithJitterFactor(keyBackoffJitter).
		ReturnLastFailure().
		Build()

	return failsafe.With[T](policy).
		WithContext(ctx).
		GetWithExecution(func(exec failsafe.Execution[T]) (T, error) {
			attemptCtx, cancel := context.WithTimeout(exec.Context(), s.callTimeout)
			defer cancel()
			return op(attemptCtx)
		})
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

type sealInstruments struct {
	versionUnavailable metric.Int64Counter
}

var sealMetrics = sync.OnceValue(func() sealInstruments {
	meter := otel.Meter(instrumentationName)
	versionUnavailable, _ := meter.Int64Counter("strait_seal_key_version_unavailable_total")
	return sealInstruments{versionUnavailable: versionUnavailable}
})
