package crypto

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustIdempotencyKey(t *testing.T, subject IdempotencySubject) string {
	t.Helper()
	key, err := IdempotencyKey(subject)
	require.NoError(t, err)
	return key
}

func TestIdempotencyKey(t *testing.T) {
	t.Parallel()

	run := IdempotencySubject{ProjectID: "project-1", RunID: "run-1"}

	t.Run("CRY-031 every attempt of one run derives the same key", func(t *testing.T) {
		t.Parallel()
		want := mustIdempotencyKey(t, run)
		for range 5 {
			assert.Equal(t, want, mustIdempotencyKey(t, run))
		}
	})

	t.Run("CRY-031 the derivation is fixed across releases", func(t *testing.T) {
		t.Parallel()
		// A changed derivation would give a redelivered call a new key.
		assert.Equal(t, "ik_d38f272c2bdbc7147595f3c4328b32d0", mustIdempotencyKey(t, run))
	})

	t.Run("CRY-031 different runs, projects, steps and actions derive different keys", func(t *testing.T) {
		t.Parallel()
		subjects := []IdempotencySubject{
			run,
			{ProjectID: "project-1", RunID: "run-2"},
			{ProjectID: "project-2", RunID: "run-1"},
			{ProjectID: "project-1", RunID: "run-1", StepID: "step-1"},
			{ProjectID: "project-1", RunID: "run-1", ActionID: "action-1"},
			{ProjectID: "project-1", ActionID: "action-1"},
		}
		seen := make(map[string]IdempotencySubject, len(subjects))
		for _, subject := range subjects {
			key := mustIdempotencyKey(t, subject)
			previous, dup := seen[key]
			assert.False(t, dup, "%+v and %+v share a key", previous, subject)
			seen[key] = subject
		}
	})

	t.Run("CRY-031 a value moved between fields derives a different key", func(t *testing.T) {
		t.Parallel()
		a := mustIdempotencyKey(t, IdempotencySubject{ProjectID: "ab", RunID: "c"})
		b := mustIdempotencyKey(t, IdempotencySubject{ProjectID: "a", RunID: "bc"})
		assert.NotEqual(t, a, b)
	})

	t.Run("CRY-031 the key does not expose the ids it came from", func(t *testing.T) {
		t.Parallel()
		key := mustIdempotencyKey(t, run)
		assert.NotContains(t, key, run.RunID)
		assert.NotContains(t, key, run.ProjectID)
	})

	t.Run("CRY-031 a subject with no run and no action is refused", func(t *testing.T) {
		t.Parallel()
		_, err := IdempotencyKey(IdempotencySubject{ProjectID: "project-1", StepID: "step-1"})
		require.ErrorIs(t, err, ErrIdempotencySubject)
	})
}
