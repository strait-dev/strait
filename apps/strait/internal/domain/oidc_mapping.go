package domain

import "time"

// OIDCClaimMapping lets the machine tokens that carry one claim value into a
// project, with the permissions of a role.
type OIDCClaimMapping struct {
	ID         string `json:"id"`
	ProjectID  string `json:"project_id"`
	ClaimName  string `json:"claim_name"`
	ClaimValue string `json:"claim_value"`
	RoleID     string `json:"role_id"`
	// Scopes narrows the role. Empty means the whole role, within what a
	// machine may ever hold.
	Scopes    []string  `json:"scopes"`
	CreatedBy string    `json:"created_by,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	// RolePermissions is the role's permissions with those it inherits, filled
	// when mappings are read to admit a token.
	RolePermissions []string `json:"-"`
}
