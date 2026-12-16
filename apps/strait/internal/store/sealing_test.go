package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
)

type recordingSealer struct {
	sealed []crypto.KeyScope
	opened []crypto.KeyScope
	// failOn makes OpenValues fail on the envelope with these bytes.
	failOn string
}

func (r *recordingSealer) SealValue(_ context.Context, scope crypto.KeyScope, _ []byte) (sealed []byte, keyID string, err error) {
	r.sealed = append(r.sealed, scope)
	return []byte("envelope"), "v1", nil
}

func (r *recordingSealer) OpenValue(_ context.Context, scope crypto.KeyScope, _ []byte) ([]byte, error) {
	r.opened = append(r.opened, scope)
	return []byte("plain"), nil
}

// OpenValues returns each envelope as its own plain text.
func (r *recordingSealer) OpenValues(_ context.Context, scope crypto.KeyScope, envelopes [][]byte) ([][]byte, error) {
	r.opened = append(r.opened, scope)
	plains := make([][]byte, len(envelopes))
	for i, envelope := range envelopes {
		if r.failOn != "" && string(envelope) == r.failOn {
			return nil, &crypto.BatchError{Index: i, Err: errors.New("key store is unavailable")}
		}
		plains[i] = []byte(string(envelope))
	}
	return plains, nil
}

func TestOpenEnvironmentValuesUnit(t *testing.T) {
	t.Parallel()
	environments := []string{"parent", "child", "parent", "child"}
	sealed := []domain.SealedValue{
		domain.NewSealedValue([]byte("a")),
		domain.NewSealedValue([]byte("b")),
		domain.NewSealedValue([]byte("c")),
		domain.NewSealedValue([]byte("d")),
	}

	t.Run("PROJ-060 each environment's values open in one batch under its own scope", func(t *testing.T) {
		t.Parallel()
		sealer := &recordingSealer{}
		q := New(&mockDBTX{})
		q.SetSealer(sealer)

		values, failed, err := q.openEnvironmentValues(context.Background(), "project-1", environments, sealed)

		require.NoError(t, err)
		assert.Equal(t, -1, failed)
		require.Len(t, values, len(sealed))
		for i, want := range []string{"a", "b", "c", "d"} {
			assert.Equal(t, want, string(values[i].Reveal()))
		}
		assert.Equal(t, []crypto.KeyScope{
			{ProjectID: "project-1", EnvironmentID: "parent"},
			{ProjectID: "project-1", EnvironmentID: "child"},
		}, sealer.opened)
	})

	t.Run("PROJ-062 one value that cannot be opened returns none and names its position", func(t *testing.T) {
		t.Parallel()
		q := New(&mockDBTX{})
		q.SetSealer(&recordingSealer{failOn: "d"})

		values, failed, err := q.openEnvironmentValues(context.Background(), "project-1", environments, sealed)

		require.ErrorIs(t, err, ErrValueNotOpened)
		assert.Equal(t, 3, failed)
		assert.Nil(t, values)
	})

	t.Run("PROJ-060 no values open to an empty list, which callers index by their own empty list", func(t *testing.T) {
		t.Parallel()
		values, failed, err := New(&mockDBTX{}).openEnvironmentValues(context.Background(), "project-1", nil, nil)

		require.NoError(t, err)
		assert.Equal(t, -1, failed)
		assert.NotNil(t, values)
		assert.Empty(t, values)
	})

	t.Run("PROJ-032 nothing opens without a sealer", func(t *testing.T) {
		t.Parallel()
		values, _, err := New(&mockDBTX{}).openEnvironmentValues(context.Background(), "project-1", environments, sealed)

		require.ErrorIs(t, err, ErrSealerNotConfigured)
		require.ErrorIs(t, err, ErrValueNotOpened)
		assert.Nil(t, values)
	})
}

func TestSealValueUnit(t *testing.T) {
	t.Parallel()

	environmentKey := func(arn string, err error) *mockDBTX {
		return &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				if err != nil {
					return err
				}
				*mustBe[*string](dest[0]) = arn
				return nil
			}}
		}}
	}

	t.Run("PROJ-032 nothing is stored in plain text without a sealer", func(t *testing.T) {
		t.Parallel()
		q := New(&mockDBTX{})

		_, _, err := q.sealValue(context.Background(), "project-1", "", crypto.NewSecretString("value"))
		require.ErrorIs(t, err, ErrSealerNotConfigured)
		_, err = q.openValue(context.Background(), "project-1", "", domain.NewSealedValue([]byte("envelope")))
		require.ErrorIs(t, err, ErrSealerNotConfigured)
		require.ErrorIs(t, err, ErrValueNotOpened)
	})

	t.Run("PROJ-060 the environment's own KMS key wraps its values", func(t *testing.T) {
		t.Parallel()
		sealer := &recordingSealer{}
		q := New(environmentKey("arn:environment", nil))
		q.SetSealer(sealer)

		_, _, err := q.sealValue(context.Background(), "project-1", "env-1", crypto.NewSecretString("value"))

		require.NoError(t, err)
		assert.Equal(t, []crypto.KeyScope{{ProjectID: "project-1", EnvironmentID: "env-1", KeyID: "arn:environment"}}, sealer.sealed)
	})

	t.Run("PROJ-060 variables are sealed under the key the environment is written with", func(t *testing.T) {
		t.Parallel()
		sealer := &recordingSealer{}
		q := New(&mockDBTX{})
		q.SetSealer(sealer)

		sealed, err := q.sealVariables(context.Background(), "project-1", &domain.Environment{
			ID: "env-1", KMSKeyARN: "arn:environment", Variables: map[string]string{"B": "2", "A": "1"},
		})

		require.NoError(t, err)
		require.Len(t, sealed, 2)
		assert.Equal(t, "A", sealed[0].name)
		scope := crypto.KeyScope{ProjectID: "project-1", EnvironmentID: "env-1", KeyID: "arn:environment"}
		assert.Equal(t, []crypto.KeyScope{scope, scope}, sealer.sealed)
	})

	t.Run("PROJ-062 a failed key lookup seals nothing", func(t *testing.T) {
		t.Parallel()
		sealer := &recordingSealer{}
		lookupErr := errors.New("connection reset")
		q := New(environmentKey("", lookupErr))
		q.SetSealer(sealer)

		_, _, err := q.sealValue(context.Background(), "project-1", "env-1", crypto.NewSecretString("value"))

		require.ErrorIs(t, err, lookupErr)
		assert.Empty(t, sealer.sealed)
	})
}
