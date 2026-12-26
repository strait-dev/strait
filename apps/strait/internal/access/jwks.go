package access

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net/http"
	"sync"
	"time"

	"github.com/leonardomso/tick"
)

const (
	// jwksMaxAge is how long fetched keys are used before they are fetched
	// again, so a key the issuer removed stops working within it.
	jwksMaxAge = 5 * time.Minute
	// jwksMaxStale bounds how long keys outlive their last successful fetch
	// while the issuer cannot be reached.
	jwksMaxStale = time.Hour
	// jwksRetryInterval spaces fetches, so a stream of unknown key ids cannot
	// become a stream of requests to the issuer.
	jwksRetryInterval = 10 * time.Second
	// Between these ages a request that uses the keys has them fetched again
	// while it goes on, so a busy server does not wait at jwksMaxAge. The last
	// such fetch starts a retry interval before jwksMaxAge: one that fails must
	// not put off the fetch that is due then.
	jwksRefreshFrom  = jwksMaxAge - time.Minute
	jwksRefreshUntil = jwksMaxAge - jwksRetryInterval
	jwksFetchTimeout = 5 * time.Second
	// jwksCloseTimeout bounds Close. A fetch ends within jwksFetchTimeout unless
	// its client ignores the cancel, and that must not hold up a shutdown.
	jwksCloseTimeout = jwksFetchTimeout + time.Second
	jwksMaxBody      = 1 << 20
	jwksMinRSABits   = 2048
)

var errKeySetClosed = errors.New("key set is closed")

// KeySet is the signing keys an issuer publishes as a JWK set, fetched over
// HTTP and cached.
type KeySet struct {
	url    string
	client *http.Client
	now    func() time.Time

	// fetches owns the goroutine of the running fetch. It never fails, so one
	// fetch never stops the next.
	fetches *tick.Scope

	mu      sync.RWMutex
	closed  bool
	keys    map[string]crypto.PublicKey
	fetched time.Time
	// tried is when the last fetch started, and running is that fetch until it
	// ends.
	tried   time.Time
	running *keyFetch
	// failed is why the last fetch that ended failed, nil after one that worked.
	failed error
}

// keyFetch is one fetch of the key set.
type keyFetch struct {
	done chan struct{}
	// err is set before done is closed.
	err error
}

// NewKeySet reads the key set at url with client. A nil now is the wall clock.
func NewKeySet(url string, client *http.Client, now func() time.Time) *KeySet {
	if now == nil {
		now = time.Now
	}
	return &KeySet{url: url, client: client, now: now, fetches: tick.Open(context.Background(), tick.NoLimit)}
}

// Close starts no more fetches and waits for a running one, at most
// jwksCloseTimeout. After it, Key still answers from the keys it holds until they
// are too old. Close may be called more than once.
func (k *KeySet) Close() {
	k.mu.Lock()
	k.closed = true
	k.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), jwksCloseTimeout)
	defer cancel()
	if err := k.fetches.Drain(ctx); err != nil {
		slog.Error("fetch of the signing keys did not end", "error", err)
	}
}

// Key returns the key with this id. An id the issuer does not publish is
// ErrTokenInvalid. Keys that cannot be fetched, or not before ctx ends, are
// ErrUnavailable. So is an id that is not held while the last fetch failed: the
// issuer may have published it since.
func (k *KeySet) Key(ctx context.Context, kid string) (crypto.PublicKey, error) {
	if kid == "" {
		return nil, deny(ErrTokenInvalid, "token names no key")
	}
	if key, ok, age := k.cached(kid); ok && age < jwksMaxAge {
		if age >= jwksRefreshFrom && age < jwksRefreshUntil {
			k.fetch(ctx)
		}
		return key, nil
	}

	if err := k.refetch(ctx); err != nil {
		return nil, err
	}
	// Read again in any case: a fetch may have ended since the first read.
	key, ok, age := k.cached(kid)
	failed := k.lastFailure()
	switch {
	case age >= jwksMaxStale, !ok && failed != nil:
		return nil, denyCause(ErrUnavailable, "signing keys are unavailable", failed)
	case !ok:
		return nil, deny(ErrTokenInvalid, "token is signed with an unknown key")
	default:
		return key, nil
	}
}

// refetch waits for a fetch, when one runs or may start, until ctx ends.
func (k *KeySet) refetch(ctx context.Context) error {
	fetch := k.fetch(ctx)
	if fetch == nil {
		return nil
	}
	select {
	case <-fetch.done:
		return nil
	case <-ctx.Done():
		return denyCause(ErrUnavailable, "signing keys are unavailable", ctx.Err())
	}
}

// fetch returns the running fetch, or starts one. It is nil when the last one
// started less than jwksRetryInterval ago. After Close it has failed already.
func (k *KeySet) fetch(ctx context.Context) *keyFetch {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.running != nil {
		return k.running
	}
	now := k.now()
	if now.Sub(k.tried) < jwksRetryInterval {
		return nil
	}
	fetch := &keyFetch{done: make(chan struct{})}
	if k.closed {
		fetch.err, k.failed = errKeySetClosed, errKeySetClosed
		close(fetch.done)
		return fetch
	}
	k.tried, k.running = now, fetch
	k.fetches.Go("signing-key-fetch", func(context.Context) (tick.None, error) {
		k.runFetch(ctx, fetch)
		return tick.None{}, nil
	})
	return fetch
}

// runFetch loads the keys and wakes the requests that wait for them, also when
// the load panics: the goroutine serves every request, so it has no caller to
// hand a panic to.
func (k *KeySet) runFetch(ctx context.Context, fetch *keyFetch) {
	_, fetch.err = tick.Try(ctx, "signing-key-fetch", func(ctx context.Context) (tick.None, error) {
		return tick.None{}, k.load(ctx)
	})
	if panicked, ok := errors.AsType[*tick.PanicError](fetch.err); ok {
		slog.ErrorContext(ctx, "fetch of the signing keys panicked", "panic", panicked.Value, "stack", string(panicked.Stack))
		fetch.err = fmt.Errorf("fetch key set: panic: %v", panicked.Value)
	} else if fetch.err != nil {
		slog.WarnContext(ctx, "signing keys not fetched", "error", fetch.err)
	}
	k.mu.Lock()
	k.running, k.failed = nil, fetch.err
	k.mu.Unlock()
	close(fetch.done)
}

// lastFailure is why the keys could not be fetched the last time, or nil.
func (k *KeySet) lastFailure() error {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.failed
}

// cached returns a held key and how old the key set is. A set that was never
// fetched is infinitely old.
func (k *KeySet) cached(kid string) (crypto.PublicKey, bool, time.Duration) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	if k.fetched.IsZero() {
		return nil, false, time.Duration(math.MaxInt64)
	}
	key, ok := k.keys[kid]
	return key, ok, k.now().Sub(k.fetched)
}

type jsonWebKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Crv string `json:"crv"`
	N   string `json:"n"`
	E   string `json:"e"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func (k *KeySet) load(ctx context.Context) error {
	// The keys serve every caller, so the request that started the fetch going
	// away must not fail it for the others.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), jwksFetchTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, k.url, http.NoBody)
	if err != nil {
		return fmt.Errorf("build key set request: %w", err)
	}
	resp, err := k.client.Do(req)
	if err != nil {
		return fmt.Errorf("fetch key set: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("fetch key set: status %d", resp.StatusCode)
	}
	var set struct {
		Keys []jsonWebKey `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, jwksMaxBody)).Decode(&set); err != nil {
		return fmt.Errorf("decode key set: %w", err)
	}

	keys := make(map[string]crypto.PublicKey, len(set.Keys))
	for i := range set.Keys {
		jwk := &set.Keys[i]
		if jwk.Kid == "" || (jwk.Use != "" && jwk.Use != "sig") {
			continue
		}
		if key, err := parseJSONWebKey(*jwk); err == nil {
			keys[jwk.Kid] = key
		}
	}
	// An issuer always has a signing key. An empty set is a broken answer, and
	// taking it would sign everyone out.
	if len(keys) == 0 {
		return errors.New("key set holds no usable signing key")
	}

	k.mu.Lock()
	defer k.mu.Unlock()
	k.keys = keys
	k.fetched = k.now()
	return nil
}

func parseJSONWebKey(jwk jsonWebKey) (crypto.PublicKey, error) {
	switch {
	case jwk.Kty == "RSA":
		return parseRSAKey(jwk)
	case jwk.Kty == "EC" && jwk.Crv == "P-256":
		return parseP256Key(jwk)
	case jwk.Kty == "OKP" && jwk.Crv == "Ed25519":
		return parseEd25519Key(jwk)
	default:
		return nil, fmt.Errorf("unsupported key type %q", jwk.Kty)
	}
}

func parseRSAKey(jwk jsonWebKey) (crypto.PublicKey, error) {
	decode := base64.RawURLEncoding.DecodeString
	n, err := decode(jwk.N)
	if err != nil {
		return nil, fmt.Errorf("rsa modulus: %w", err)
	}
	e, err := decode(jwk.E)
	if err != nil {
		return nil, fmt.Errorf("rsa exponent: %w", err)
	}
	modulus := new(big.Int).SetBytes(n)
	exponent := new(big.Int).SetBytes(e)
	if modulus.BitLen() < jwksMinRSABits {
		return nil, errors.New("rsa key is shorter than 2048 bits")
	}
	if !exponent.IsInt64() || exponent.Int64() < 3 || exponent.Int64() > math.MaxInt32 || exponent.Bit(0) == 0 {
		return nil, errors.New("rsa exponent is out of range")
	}
	return &rsa.PublicKey{N: modulus, E: int(exponent.Int64())}, nil
}

func parseP256Key(jwk jsonWebKey) (crypto.PublicKey, error) {
	decode := base64.RawURLEncoding.DecodeString
	x, err := decode(jwk.X)
	if err != nil {
		return nil, fmt.Errorf("ec x: %w", err)
	}
	y, err := decode(jwk.Y)
	if err != nil {
		return nil, fmt.Errorf("ec y: %w", err)
	}
	point := append(append([]byte{4}, x...), y...)
	key, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), point)
	if err != nil {
		return nil, fmt.Errorf("ec point: %w", err)
	}
	return key, nil
}

func parseEd25519Key(jwk jsonWebKey) (crypto.PublicKey, error) {
	decode := base64.RawURLEncoding.DecodeString
	x, err := decode(jwk.X)
	if err != nil {
		return nil, fmt.Errorf("ed25519 key: %w", err)
	}
	if len(x) != ed25519.PublicKeySize {
		return nil, errors.New("ed25519 key has the wrong length")
	}
	return ed25519.PublicKey(x), nil
}
