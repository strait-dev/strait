package crypto

import (
	"context"
	"encoding/binary"
	"errors"
	"strconv"
)

// DataKeySize is the length of a data key: one AES-256 key per sealed value.
const DataKeySize = 32

// KeyScope names whose value a data key protects. A wrapped key is bound to its
// scope: unwrapping it under any other scope fails.
type KeyScope struct {
	ProjectID string
	// EnvironmentID is empty for a value that belongs to the whole project. An
	// empty environment is bound like any other: it does not match a named one.
	EnvironmentID string
	// KeyID names the environment's own wrapping key. It selects the key that
	// wraps a new data key and is not part of the binding. A provider that
	// derives its keys ignores it.
	KeyID string
}

// Validate rejects a scope with no project.
func (s KeyScope) Validate() error {
	if s.ProjectID == "" {
		return ErrKeyScope
	}
	return nil
}

// Binding returns an unambiguous encoding of the scope for use as additional
// authenticated data. Each field is length-prefixed, so no two scopes share an
// encoding.
func (s KeyScope) Binding() []byte {
	return appendLengthPrefixed(nil, s.ProjectID, s.EnvironmentID)
}

func appendLengthPrefixed(dst []byte, fields ...string) []byte {
	for _, field := range fields {
		dst = binary.BigEndian.AppendUint64(dst, uint64(len(field)))
		dst = append(dst, field...)
	}
	return dst
}

// WrappedKey is a data key encrypted by a key store. It holds nothing secret
// and is stored next to the value it protects.
type WrappedKey struct {
	// Provider is the Name of the KeyProvider that wrapped the key. A provider
	// unwraps only its own wrapped keys.
	Provider string
	// KeyID names the wrapping key: a KMS key ARN, or "local".
	KeyID string
	// KeyVersion names the version of the wrapping key that was current when the
	// data key was wrapped.
	KeyVersion string
	// Blob is the encrypted data key.
	Blob []byte
}

// DataKey is a freshly generated data key in both forms.
type DataKey struct {
	Plaintext Secret
	Wrapped   WrappedKey
}

// KeyProvider is the key store seam. It generates data keys wrapped by a key it
// holds and unwraps them again. Callers encrypt values with the data key and
// never see the wrapping key.
//
// Every method honors ctx and makes at most one call to the key store; the
// caller owns timeouts and retries. Errors match one of the ErrKey sentinels
// and never carry key material.
type KeyProvider interface {
	// Name identifies the adapter. It is stored in every WrappedKey.
	Name() string
	// NewDataKey returns a new random data key wrapped for scope with the
	// current wrapping key.
	NewDataKey(ctx context.Context, scope KeyScope) (DataKey, error)
	// UnwrapDataKey returns the data key inside wrapped. It fails unless scope
	// is the scope the key was wrapped for.
	UnwrapDataKey(ctx context.Context, scope KeyScope, wrapped WrappedKey) (Secret, error)
}

// BatchKeyProvider is a KeyProvider that unwraps several data keys of one scope
// in one operation, doing the work they share once. It adds no reuse of data
// keys: every wrapped key is unwrapped by itself, and nothing is kept after the
// call.
type BatchKeyProvider interface {
	KeyProvider
	// UnwrapDataKeys returns the data keys inside wrapped, in order, under the
	// rules of UnwrapDataKey. It returns every key or none. A failure of one
	// wrapped key is a *BatchError naming it.
	UnwrapDataKeys(ctx context.Context, scope KeyScope, wrapped []WrappedKey) ([]Secret, error)
}

// BatchError says which item of a batch failed. It matches what Err matches.
type BatchError struct {
	Index int
	Err   error
}

func (e *BatchError) Error() string {
	return "batch item " + strconv.Itoa(e.Index) + ": " + e.Err.Error()
}

// Unwrap returns the failure of the item.
func (e *BatchError) Unwrap() error { return e.Err }

// Typed failures of a KeyProvider. An error can match more than one: a deleted
// key found while unwrapping is both ErrKeyDeleted and
// ErrKeyVersionUnavailable.
var (
	// ErrKeyStoreUnavailable means the key store could not be reached or failed
	// internally. A retry can succeed.
	ErrKeyStoreUnavailable = errors.New("crypto: key store is unavailable")
	// ErrKeyStoreThrottled means the key store refused the call for rate limits.
	// A retry after a delay can succeed.
	ErrKeyStoreThrottled = errors.New("crypto: key store throttled the request")
	// ErrKeyStoreTimeout means the key store did not answer before the deadline.
	ErrKeyStoreTimeout = errors.New("crypto: key store did not answer in time")
	// ErrKeyDisabled means the wrapping key exists but is disabled.
	ErrKeyDisabled = errors.New("crypto: wrapping key is disabled")
	// ErrKeyDeleted means the wrapping key is deleted, scheduled for deletion or
	// unknown to the key store.
	ErrKeyDeleted = errors.New("crypto: wrapping key is deleted")
	// ErrKeyAccessDenied means the key store refused the caller's credentials.
	ErrKeyAccessDenied = errors.New("crypto: access to the wrapping key is denied")
	// ErrKeyVersionUnavailable means the key version that wrapped a data key is
	// gone, so the value cannot be opened with the current configuration.
	ErrKeyVersionUnavailable = errors.New("crypto: key version is unavailable")
	// ErrWrappedKeyInvalid means a wrapped key does not authenticate: it was
	// changed, or it belongs to another scope or wrapping key.
	ErrWrappedKeyInvalid = errors.New("crypto: wrapped key is invalid")
	// ErrForeignWrappedKey means another provider wrapped the key.
	ErrForeignWrappedKey = errors.New("crypto: wrapped key belongs to another key provider")
	// ErrKeyScope means a scope has no project.
	ErrKeyScope = errors.New("crypto: key scope has no project")
)
