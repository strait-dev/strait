package access

import (
	"context"
	"errors"
	"slices"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// projectPathFake maps a project to its organization.
type projectPathFake struct {
	orgs map[string]string
	err  error
}

func (f projectPathFake) GetProject(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
	if f.err != nil {
		return nil, f.err
	}
	org, ok := f.orgs[scope.ProjectID()]
	if !ok {
		return nil, store.ErrProjectNotFound
	}
	return &domain.Project{ID: scope.ProjectID(), OrgID: org}, nil
}

func TestProjectPathScope(t *testing.T) {
	t.Parallel()

	projects := ProjectPaths{Store: projectPathFake{orgs: map[string]string{
		"own": "org-1", "sibling": "org-1", "foreign": "org-2", "orphan": "",
	}}}
	every := []ProjectAction{
		ProjectRead, ProjectDelete, ProjectSuspend, ProjectSettingsRead, ProjectSettingsWrite,
		ProjectUsageRead, ProjectBudget,
	}
	callers := map[string]Actor{
		"the secret naming no project": {Kind: KindInternal},
		"the secret in a project":      {Kind: KindInternal, ProjectID: "own"},
		"a project key":                {Kind: KindAPIKey, ProjectID: "own"},
		"an organization key":          {Kind: KindAPIKey, ProjectID: "own", OrgID: "org-1"},
		"an environment key":           {Kind: KindAPIKey, ProjectID: "own", EnvironmentID: "env-a"},
		"an environment bound org key": {Kind: KindAPIKey, ProjectID: "own", OrgID: "org-1", EnvironmentID: "env-a"},
		"a person":                     {Kind: KindUser, ID: "user-1", ProjectID: "own"},
		"a person with no project":     {Kind: KindUser, ID: "user-1"},
		"a machine":                    {Kind: KindMachine, ProjectID: "own"},
		"a run token":                  {Kind: KindRunToken, ProjectID: "own"},
		"an unknown caller":            {},
	}

	anyOwner := []ProjectAction{ProjectRead, ProjectDelete, ProjectSettingsRead, ProjectSettingsWrite, ProjectUsageRead, ProjectBudget}
	reads := []ProjectAction{ProjectRead, ProjectSettingsRead, ProjectUsageRead}
	shared := []ProjectAction{ProjectSettingsRead, ProjectSettingsWrite, ProjectUsageRead, ProjectBudget}

	// allowed[caller][target] lists the actions that pass; every other action is refused.
	allowed := map[string]map[string][]ProjectAction{
		"the secret naming no project": {
			"own": {ProjectRead, ProjectDelete, ProjectSuspend}, "sibling": {ProjectRead, ProjectDelete, ProjectSuspend},
			"foreign": {ProjectRead, ProjectDelete, ProjectSuspend},
		},
		"the secret in a project":      {"own": every, "sibling": every},
		"a project key":                {"own": anyOwner},
		"an organization key":          {"own": anyOwner, "sibling": append([]ProjectAction{ProjectRead}, shared...)},
		"an environment key":           {"own": reads},
		"an environment bound org key": {"own": reads},
		"a person":                     {"own": anyOwner},
		"a machine":                    {"own": anyOwner},
	}

	for name, actor := range callers {
		for _, target := range []string{"own", "sibling", "foreign"} {
			t.Run("ACC-160 "+name+" on "+target, func(t *testing.T) {
				t.Parallel()
				for _, action := range every {
					scope, err := projects.Scope(context.Background(), actor, action, target)
					if slices.Contains(allowed[name][target], action) {
						require.NoError(t, err, "action %d", action)
						assert.Equal(t, target, scope.ProjectID(), "action %d", action)
						continue
					}
					require.ErrorIs(t, err, ErrForbidden, "action %d", action)
					assert.Empty(t, scope.ProjectID(), "action %d", action)
				}
			})
		}
	}

	t.Run("no project is named", func(t *testing.T) {
		t.Parallel()
		for _, action := range every {
			_, err := projects.Scope(context.Background(), Actor{Kind: KindInternal}, action, "")
			assert.ErrorIs(t, err, ErrForbidden, "action %d", action)
		}
	})

	t.Run("an action the rule does not know is refused", func(t *testing.T) {
		t.Parallel()
		_, err := projects.Scope(context.Background(), Actor{Kind: KindInternal}, ProjectAction(0), "own")
		assert.ErrorIs(t, err, ErrForbidden)
	})

	t.Run("projects without an organization or that are gone never match", func(t *testing.T) {
		t.Parallel()
		for _, target := range []string{"orphan", "gone"} {
			_, err := projects.Scope(context.Background(), Actor{Kind: KindInternal, ProjectID: "own"}, ProjectDelete, target)
			require.ErrorIs(t, err, ErrForbidden, target)
			own := Actor{Kind: KindAPIKey, ProjectID: target}
			_, err = projects.Scope(context.Background(), own, ProjectBudget, target)
			require.ErrorIs(t, err, ErrForbidden, target)
		}
	})

	t.Run("an organization key is held to the organization it was given", func(t *testing.T) {
		t.Parallel()
		_, err := projects.Scope(context.Background(), Actor{Kind: KindAPIKey, ProjectID: "own", OrgID: "org-2"}, ProjectBudget, "sibling")
		assert.ErrorIs(t, err, ErrForbidden)
	})

	t.Run("a lookup that fails is not a refusal", func(t *testing.T) {
		t.Parallel()
		broken := ProjectPaths{Store: projectPathFake{err: errors.New("database unavailable")}}
		_, err := broken.Scope(context.Background(), Actor{Kind: KindAPIKey, ProjectID: "own"}, ProjectSettingsRead, "own")
		require.ErrorIs(t, err, ErrUnavailable)
		assert.NotErrorIs(t, err, ErrForbidden)
	})
}
