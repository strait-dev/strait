package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// unitScopeProjectID is a well formed project id for tests that run against a
// fake database: a scoped query refuses anything else before it is sent.
const unitScopeProjectID = "01890000-0000-7000-8000-000000000001"

const unitScopeEnvironmentID = "01890000-0000-7000-8000-000000000002"

func scopedEnvironment() Scope {
	scope, err := NewScope(unitScopeProjectID, unitScopeEnvironmentID)
	if err != nil {
		panic(err)
	}
	return scope
}

func scopedProject(projectID string) ProjectScope { //nolint:unparam // The integration tests pass other projects.
	scope, err := NewProjectScope(projectID)
	if err != nil {
		panic(err)
	}
	return scope
}

func unitOrgScope() OrgScope {
	scope, err := NewOrgScope("org-1", unitScopeProjectID)
	if err != nil {
		panic(err)
	}
	return scope
}

// unitRunInScope answers the scope check a run write makes before it writes.
func unitRunInScope(id string) func(context.Context, string, ...any) (pgx.Rows, error) {
	return func(context.Context, string, ...any) (pgx.Rows, error) {
		return &mockRows{scanFns: []func(...any) error{func(dest ...any) error {
			*mustBe[*string](dest[0]) = id
			return nil
		}}}, nil
	}
}
