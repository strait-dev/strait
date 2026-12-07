//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A job write names its row by id and its tenant by scope. A scope of another
// project or of another environment changes nothing.
func TestScopedJobWritesHoldTheScope(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	project := scopedProject(newID())
	staging := mustEnvironmentScope(t, ctx, q, project, "staging")
	production := mustEnvironmentScope(t, ctx, q, project, "production")
	other := scopedProject(newID())

	outsiders := []struct {
		name  string
		scope store.TenantScope
	}{
		{name: "another project", scope: other},
		{name: "another environment", scope: production},
	}

	job := mustTaggedJob(t, ctx, q, project.ProjectID(), staging.EnvironmentID())
	read := func(t *testing.T) *domain.Job {
		t.Helper()
		got, err := q.GetJob(ctx, job.ID)
		require.NoError(t, err)
		return got
	}

	for _, outsider := range outsiders {
		t.Run("DB-004 an update from "+outsider.name+" changes nothing", func(t *testing.T) {
			stolen := *read(t)
			stolen.Name = "stolen"
			// An environment scope names its own environment on the row, so the
			// statement's filter is what refuses it.
			if env, ok := outsider.scope.(store.Scope); ok {
				stolen.EnvironmentID = env.EnvironmentID()
			}
			require.ErrorIs(t, q.UpdateJob(ctx, outsider.scope, &stolen), store.ErrJobVersionConflict)
			assert.Equal(t, job.Name, read(t).Name)
		})

		t.Run("DB-004 a pause from "+outsider.name+" changes nothing", func(t *testing.T) {
			require.ErrorIs(t, q.PauseJob(ctx, outsider.scope, job.ID, "stolen"), store.ErrJobNotFound)
			assert.False(t, read(t).Paused)
		})

		t.Run("DB-004 a resume from "+outsider.name+" changes nothing", func(t *testing.T) {
			require.NoError(t, q.PauseJob(ctx, staging, job.ID, "mine"))
			require.ErrorIs(t, q.ResumeJob(ctx, outsider.scope, job.ID), store.ErrJobNotFound)
			assert.True(t, read(t).Paused)
			require.NoError(t, q.ResumeJob(ctx, staging, job.ID))
		})

		t.Run("DB-004 a batch disable from "+outsider.name+" changes nothing", func(t *testing.T) {
			changed, err := q.BatchUpdateJobsEnabled(ctx, outsider.scope, []string{job.ID}, false)
			require.NoError(t, err)
			assert.Zero(t, changed)
			assert.True(t, read(t).Enabled)
		})

		t.Run("DB-004 an endpoint change from "+outsider.name+" changes nothing", func(t *testing.T) {
			err := q.UpdateJobEndpoint(ctx, outsider.scope, job.ID, "https://stolen.example.com", "", "secret")
			require.ErrorIs(t, err, store.ErrJobNotFound)
			assert.Equal(t, job.EndpointURL, read(t).EndpointURL)
		})

		t.Run("DB-004 a delete from "+outsider.name+" removes nothing", func(t *testing.T) {
			require.ErrorIs(t, q.DeleteJob(ctx, outsider.scope, job.ID), store.ErrJobNotFound)
			assert.Equal(t, job.ID, read(t).ID)
		})
	}

	t.Run("DB-004 an environment scope cannot move a job out of its environment", func(t *testing.T) {
		moved := *read(t)
		moved.EnvironmentID = production.EnvironmentID()
		require.ErrorIs(t, q.UpdateJob(ctx, staging, &moved), store.ErrScopeMismatch)
		assert.Equal(t, staging.EnvironmentID(), read(t).EnvironmentID)
	})

	t.Run("DB-004 the job's own scope updates, pauses, disables and deletes it", func(t *testing.T) {
		renamed := *read(t)
		renamed.Name = "renamed"
		require.NoError(t, q.UpdateJob(ctx, staging, &renamed))
		assert.Equal(t, "renamed", read(t).Name)

		require.NoError(t, q.UpdateJobEndpoint(ctx, project, job.ID, "https://moved.example.com", "", "secret"))
		assert.Equal(t, "https://moved.example.com", read(t).EndpointURL)

		changed, err := q.BatchUpdateJobsEnabled(ctx, staging, []string{job.ID}, false)
		require.NoError(t, err)
		assert.Equal(t, int64(1), changed)

		require.NoError(t, q.PauseJob(ctx, project, job.ID, "mine"))
		require.NoError(t, q.ResumeJob(ctx, project, job.ID))
		require.NoError(t, q.DeleteJob(ctx, staging, job.ID))
		_, err = q.GetJob(ctx, job.ID)
		require.ErrorIs(t, err, store.ErrJobNotFound)
	})
}
