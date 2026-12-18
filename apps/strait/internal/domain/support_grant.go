package domain

import "time"

// SupportKeyTag starts every support key. An API key has hex digits where it has "support_".
const SupportKeyTag = "strait_support_"

const (
	// SupportKeySecretLen is how many hex digits follow the tag.
	SupportKeySecretLen = 64
	// SupportKeyPrefixLen is how much of a key is stored in clear: the tag and 5 digits.
	SupportKeyPrefixLen = len(SupportKeyTag) + 5
	// MaxSupportGrantHours is the longest time a support grant is good for.
	MaxSupportGrantHours = 72
	// MaxOpenSupportGrants is how many grants of one project can be good at the same time.
	MaxOpenSupportGrants = 20
	// SupportGrantRetention is how long a grant is kept after it ended.
	SupportGrantRetention = 30 * 24 * time.Hour
)

// SupportGrant lets staff of the operator read the debug bundles of one project for a limited time. An admin of
// the project makes it.
type SupportGrant struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	// EnvironmentID is empty for a grant of every environment.
	EnvironmentID string `json:"environment_id,omitempty"`
	Name          string `json:"name"`
	KeyHash       string `json:"-"`
	KeyPrefix     string `json:"key_prefix"`
	// ValuesAllowed lets the reader see payloads and outputs as the project does.
	ValuesAllowed bool       `json:"values_allowed" doc:"False: the reader sees hashes of payloads and outputs. True: the reader sees them as the project does, with secrets still hidden."`
	CreatedBy     string     `json:"created_by"`
	CreatedAt     time.Time  `json:"created_at"`
	ExpiresAt     time.Time  `json:"expires_at"`
	RevokedAt     *time.Time `json:"revoked_at,omitempty"`
}
