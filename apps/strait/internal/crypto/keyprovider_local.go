package crypto

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// LocalKeyProviderName is the Name of the local-key adapter.
const LocalKeyProviderName = "local"

// MinLocalKeyLength is the shortest app key the local provider accepts. The key
// is not stretched, so a short passphrase could be guessed from a database dump.
const MinLocalKeyLength = 32

const (
	localKeyID          = "local"
	localKeySalt        = "strait/local-key-provider/v1"
	localKeyVersionSize = 8
)

// ErrInvalidLocalKey means the local key is missing or too short.
var ErrInvalidLocalKey = errors.New("crypto: local key must be at least 32 bytes")

// LocalKeyProvider wraps data keys with a key derived from the application key,
// for self-hosting, development and tests. Each project and environment gets
// its own derived wrapping key.
type LocalKeyProvider struct {
	current  string
	versions map[string]Secret
}

var _ BatchKeyProvider = (*LocalKeyProvider)(nil)

// NewLocalKeyProvider returns a provider that wraps new data keys with current
// and still unwraps keys wrapped with any of previous. Removing a key from
// previous makes the values it wrapped fail with ErrKeyVersionUnavailable.
// Empty previous keys are ignored.
func NewLocalKeyProvider(current Secret, previous ...Secret) (*LocalKeyProvider, error) {
	if current.Len() < MinLocalKeyLength {
		return nil, ErrInvalidLocalKey
	}
	currentVersion, err := localKeyVersion(current)
	if err != nil {
		return nil, err
	}
	provider := &LocalKeyProvider{
		current:  currentVersion,
		versions: map[string]Secret{currentVersion: NewSecret(current.Reveal())},
	}
	for _, key := range previous {
		if key.Len() == 0 {
			continue
		}
		if key.Len() < MinLocalKeyLength {
			return nil, ErrInvalidLocalKey
		}
		version, versionErr := localKeyVersion(key)
		if versionErr != nil {
			return nil, versionErr
		}
		provider.versions[version] = NewSecret(key.Reveal())
	}
	return provider, nil
}

// Name returns "local".
func (*LocalKeyProvider) Name() string { return LocalKeyProviderName }

// NewDataKey returns a random data key wrapped for scope with the current key.
func (p *LocalKeyProvider) NewDataKey(ctx context.Context, scope KeyScope) (DataKey, error) {
	if err := checkLocalCall(ctx, scope); err != nil {
		return DataKey{}, err
	}
	aead, err := p.wrappingCipher(p.current, scope)
	if err != nil {
		return DataKey{}, err
	}

	plain := make([]byte, DataKeySize)
	defer clear(plain)
	if _, err := rand.Read(plain); err != nil {
		return DataKey{}, fmt.Errorf("generate data key: %w", err)
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return DataKey{}, fmt.Errorf("generate wrapping nonce: %w", err)
	}

	return DataKey{
		Plaintext: NewSecret(plain),
		Wrapped: WrappedKey{
			Provider:   LocalKeyProviderName,
			KeyID:      localKeyID,
			KeyVersion: p.current,
			Blob:       aead.Seal(nonce, nonce, plain, localWrapBinding(p.current, scope)),
		},
	}, nil
}

// UnwrapDataKey returns the data key inside wrapped.
func (p *LocalKeyProvider) UnwrapDataKey(ctx context.Context, scope KeyScope, wrapped WrappedKey) (Secret, error) {
	if err := checkLocalCall(ctx, scope); err != nil {
		return Secret{}, err
	}
	return p.unwrap(scope, wrapped, nil)
}

// UnwrapDataKeys returns the data keys inside wrapped, deriving the scope's
// wrapping key once per key version rather than once per data key. The derived
// keys live only for this call.
func (p *LocalKeyProvider) UnwrapDataKeys(ctx context.Context, scope KeyScope, wrapped []WrappedKey) ([]Secret, error) {
	if err := checkLocalCall(ctx, scope); err != nil {
		return nil, err
	}
	ciphers := make(map[string]cipher.AEAD, 1)
	keys := make([]Secret, 0, len(wrapped))
	for i := range wrapped {
		key, err := p.unwrap(scope, wrapped[i], ciphers)
		if err != nil {
			for _, unwrapped := range keys {
				unwrapped.Destroy()
			}
			return nil, &BatchError{Index: i, Err: err}
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// unwrap opens one wrapped key. ciphers, when not nil, keeps the wrapping
// cipher of each key version for the rest of the caller's batch, which must all
// be of the same scope.
func (p *LocalKeyProvider) unwrap(scope KeyScope, wrapped WrappedKey, ciphers map[string]cipher.AEAD) (Secret, error) {
	if wrapped.Provider != LocalKeyProviderName {
		return Secret{}, ErrForeignWrappedKey
	}
	if wrapped.KeyID != localKeyID {
		return Secret{}, ErrWrappedKeyInvalid
	}
	if _, ok := p.versions[wrapped.KeyVersion]; !ok {
		return Secret{}, ErrKeyVersionUnavailable
	}
	aead, ok := ciphers[wrapped.KeyVersion]
	if !ok {
		var err error
		if aead, err = p.wrappingCipher(wrapped.KeyVersion, scope); err != nil {
			return Secret{}, err
		}
		if ciphers != nil {
			ciphers[wrapped.KeyVersion] = aead
		}
	}
	if len(wrapped.Blob) < aead.NonceSize() {
		return Secret{}, ErrWrappedKeyInvalid
	}
	nonce, sealed := wrapped.Blob[:aead.NonceSize()], wrapped.Blob[aead.NonceSize():]
	plain, err := aead.Open(nil, nonce, sealed, localWrapBinding(wrapped.KeyVersion, scope))
	if err != nil || len(plain) != DataKeySize {
		return Secret{}, ErrWrappedKeyInvalid
	}
	defer clear(plain)
	return NewSecret(plain), nil
}

func (p *LocalKeyProvider) wrappingCipher(version string, scope KeyScope) (cipher.AEAD, error) {
	root := p.versions[version].Reveal()
	defer clear(root)
	info := "wrapping-key\x00" + string(scope.Binding())
	key, err := hkdf.Key(sha256.New, root, []byte(localKeySalt), info, DataKeySize)
	if err != nil {
		return nil, fmt.Errorf("derive wrapping key: %w", err)
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("wrapping cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("wrapping cipher mode: %w", err)
	}
	return aead, nil
}

// localKeyVersion derives a public identifier for an app key. It reveals
// nothing usable about the key and lets a value name the key that wrapped it.
func localKeyVersion(key Secret) (string, error) {
	root := key.Reveal()
	defer clear(root)
	id, err := hkdf.Key(sha256.New, root, []byte(localKeySalt), "key-version", localKeyVersionSize)
	if err != nil {
		return "", fmt.Errorf("derive key version: %w", err)
	}
	return hex.EncodeToString(id), nil
}

func localWrapBinding(version string, scope KeyScope) []byte {
	return append(appendLengthPrefixed(nil, LocalKeyProviderName, version), scope.Binding()...)
}

func checkLocalCall(ctx context.Context, scope KeyScope) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("%w: %w", ErrKeyStoreTimeout, err)
		}
		return fmt.Errorf("local key provider: %w", err)
	}
	return scope.Validate()
}
