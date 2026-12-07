package store

// unitScopeProjectID is a well formed project id for tests that run against a
// fake database: a scoped query refuses anything else before it is sent.
const unitScopeProjectID = "01890000-0000-7000-8000-000000000001"

func scopedProject(projectID string) ProjectScope {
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
