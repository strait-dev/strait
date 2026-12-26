package worker

import (
	"encoding/json"
	"fmt"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

// cachedJob is the value the worker job caches hold. domain.Job hides the
// endpoint signing secret, the preferred regions, and the cache version from
// JSON, so a job that crossed Redis or the cache bus came back without them:
// the first dispatch (served from the database) was signed and every later one
// was not. cachedJob carries those fields across the wire explicitly.
//
// The signing secret crosses only in its sealed form (the "enc:" field the
// database stores). The plaintext is never written to Redis. A secret that is
// not sealed (a legacy row) is not copied: the entry is marked
// signingSecretUnavailable and readers treat it as a cache miss so the job is
// reloaded from the database.
//
//nolint:recvcheck // UnmarshalJSON needs a pointer receiver; MarshalJSON takes a value so every cachedJob encodes the hidden fields.
type cachedJob struct {
	domain.Job

	signingSecretUnavailable bool
}

// cachedJobWire is the JSON shape of a cachedJob. The Cached* fields hold what
// domain.Job omits from its own JSON.
type cachedJobWire struct {
	domain.Job

	CachedSigningSecretSealed      string   `json:"cached_signing_secret_sealed,omitempty"`
	CachedSigningSecretUnavailable bool     `json:"cached_signing_secret_unavailable,omitempty"`
	CachedPreferredRegions         []string `json:"cached_preferred_regions,omitempty"`
	CachedCacheVersion             int64    `json:"cached_cache_version,omitempty"`
}

func newCachedJob(job *domain.Job) *cachedJob {
	if job == nil {
		return nil
	}
	return &cachedJob{Job: *cloneJob(job)}
}

// withoutPlaintextSecret is what a cache over Redis keeps of an entry, in this process as there: a signing secret that is
// not sealed is left out and the entry marked, so the job is read from the database.
func withoutPlaintextSecret(c *cachedJob) *cachedJob {
	if c == nil || c.EndpointSigningSecret == "" || straitcrypto.IsEncryptedField(c.EndpointSigningSecret) {
		return c
	}
	kept := *c
	kept.EndpointSigningSecret, kept.signingSecretUnavailable = "", true
	return &kept
}

func cloneCachedJob(c *cachedJob) *cachedJob {
	if c == nil {
		return nil
	}
	return &cachedJob{Job: *cloneJob(&c.Job), signingSecretUnavailable: c.signingSecretUnavailable}
}

//nolint:gocritic // a value receiver, so a cachedJob value never encodes past the sealing rules
func (c cachedJob) MarshalJSON() ([]byte, error) {
	wire := cachedJobWire{
		Job:                    c.Job,
		CachedPreferredRegions: c.PreferredRegions,
		CachedCacheVersion:     c.CacheVersion,
	}
	switch {
	case c.EndpointSigningSecret == "":
		wire.CachedSigningSecretUnavailable = c.signingSecretUnavailable
	case straitcrypto.IsEncryptedField(c.EndpointSigningSecret):
		wire.CachedSigningSecretSealed = c.EndpointSigningSecret
	default:
		wire.CachedSigningSecretUnavailable = true
	}
	// The embedded Job tags already omit EndpointSigningSecret, so the
	// plaintext cannot reach the encoded bytes.
	b, err := json.Marshal(wire)
	if err != nil {
		return nil, fmt.Errorf("encode cached job: %w", err)
	}
	return b, nil
}

func (c *cachedJob) UnmarshalJSON(data []byte) error {
	var wire cachedJobWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return fmt.Errorf("decode cached job: %w", err)
	}
	c.Job = wire.Job
	c.EndpointSigningSecret = wire.CachedSigningSecretSealed
	c.PreferredRegions = wire.CachedPreferredRegions
	c.CacheVersion = wire.CachedCacheVersion
	c.signingSecretUnavailable = wire.CachedSigningSecretUnavailable
	return nil
}

// job returns the cached job, or nil when the entry cannot serve a dispatch
// without a database reload.
func (c *cachedJob) job() *domain.Job {
	if c == nil || c.signingSecretUnavailable {
		return nil
	}
	return cloneJob(&c.Job)
}
