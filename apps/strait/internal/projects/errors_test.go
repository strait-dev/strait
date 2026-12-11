package projects_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

// failingStore answers the calls below with one error.
type failingStore struct {
	projects.Store

	err error
}

func (f failingStore) GetProject(context.Context, store.ProjectScope) (*domain.Project, error) {
	return nil, f.err
}

func (f failingStore) CreateJobSecret(context.Context, store.TenantScope, *domain.JobSecret) error {
	return f.err
}

func (f failingStore) ListJobSecretsByJob(context.Context, store.ProjectScope, string, string) ([]domain.JobSecret, error) {
	return nil, f.err
}

func TestServiceErrorsAreTyped(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)

	t.Run("PROJ-074 each store failure has its typed error", func(t *testing.T) {
		t.Parallel()
		for cause, want := range map[error]error{
			store.ErrProjectNotFound:           projects.ErrProjectNotFound,
			store.ErrProjectDeleted:            projects.ErrProjectNotFound,
			store.ErrProjectActiveRuns:         projects.ErrActiveRuns,
			store.ErrProjectSlugTaken:          projects.ErrSlugTaken,
			store.ErrEnvironmentSlugTaken:      projects.ErrSlugTaken,
			store.ErrEnvironmentNotFound:       projects.ErrEnvironmentNotFound,
			store.ErrEnvironmentParentNotFound: projects.ErrEnvironmentNotFound,
			store.ErrEnvironmentLimitExceeded:  projects.ErrLimitReached,
			store.ErrStandardEnvironment:       projects.ErrStandardEnvironmentProtected,
			store.ErrEnvironmentHasChildren:    projects.ErrEnvironmentInUse,
			store.ErrEnvironmentInUse:          projects.ErrEnvironmentInUse,
			store.ErrEnvironmentParentCycle:    projects.ErrParentCycle,
			store.ErrEnvironmentParentDepth:    projects.ErrParentDepthExceeded,
			store.ErrJobSecretNotFound:         projects.ErrSecretNotFound,
			store.ErrJobSecretExists:           projects.ErrSecretExists,
			store.ErrNotOrgMember:              projects.ErrNotOrgMember,
			store.ErrConnectionNotFound:        projects.ErrConnectionNotFound,
			store.ErrConnectionExists:          projects.ErrConnectionExists,
			store.ErrConnectionRevoked:         projects.ErrConnectionRevoked,
		} {
			_, err := projects.NewService(failingStore{err: fmt.Errorf("query: %w", cause)}).Project(ctx, scope)
			require.ErrorIs(t, err, want, cause.Error())
			assert.ErrorIs(t, err, cause, "the cause stays reachable")
		}
	})

	t.Run("PROJ-074 a store with no sealer is a seal or open failure", func(t *testing.T) {
		t.Parallel()
		svc := projects.NewService(failingStore{err: store.ErrSealerNotConfigured})

		err := svc.CreateSecret(ctx, scope, &domain.JobSecret{SecretKey: "K"})
		require.ErrorIs(t, err, projects.ErrSealUnavailable)
		_, err = svc.OpenJobSecrets(ctx, scope, "job-1", "")
		assert.ErrorIs(t, err, projects.ErrOpenUnavailable)
	})

	t.Run("an unknown failure passes through unchanged", func(t *testing.T) {
		t.Parallel()
		unknown := errors.New("connection reset")

		_, err := projects.NewService(failingStore{err: unknown}).Project(ctx, scope)

		assert.Equal(t, unknown, err)
	})

	t.Run("PROJ-062 a key provider failure keeps both typed errors", func(t *testing.T) {
		t.Parallel()
		svc := projects.NewService(failingStore{
			err: fmt.Errorf("open: %w: %w", projects.ErrOpenUnavailable, crypto.ErrKeyStoreUnavailable),
		})

		_, err := svc.OpenJobSecrets(ctx, scope, "job-1", "")

		require.ErrorIs(t, err, projects.ErrOpenUnavailable)
		assert.ErrorIs(t, err, crypto.ErrKeyStoreUnavailable)
	})
}
