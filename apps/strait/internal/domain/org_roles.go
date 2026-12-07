package domain

import (
	"fmt"
	"strings"
)

// OrgRole is a person's standing in an organization. It grants no access to a
// project: project access comes only from a project role.
type OrgRole string

const (
	OrgRoleOwner  OrgRole = "owner"
	OrgRoleAdmin  OrgRole = "admin"
	OrgRoleMember OrgRole = "member"
)

// OrgMembership is what a person is in the organization of one project.
type OrgMembership struct {
	// OrgID is the organization of the project, and empty for a project in no
	// organization.
	OrgID string
	// Role is empty when the person is not a member.
	Role OrgRole
}

// OrgMember is one person of an organization.
type OrgMember struct {
	UserID string
	Role   OrgRole
}

// ManagesOrg reports whether the role administers the organization.
func (r OrgRole) ManagesOrg() bool {
	return r == OrgRoleOwner || r == OrgRoleAdmin
}

// ParseOrgRole reads the role the sign-in service sends. The service may list
// several roles separated by commas, and the highest one counts. An empty value
// is a plain member.
func ParseOrgRole(value string) (OrgRole, error) {
	if strings.TrimSpace(value) == "" {
		return OrgRoleMember, nil
	}
	held := map[OrgRole]bool{}
	for part := range strings.SplitSeq(value, ",") {
		held[OrgRole(strings.TrimSpace(part))] = true
	}
	for _, role := range []OrgRole{OrgRoleOwner, OrgRoleAdmin, OrgRoleMember} {
		if held[role] {
			return role, nil
		}
	}
	return "", fmt.Errorf("unknown organization role %q", value)
}
