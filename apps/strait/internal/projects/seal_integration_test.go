//go:build integration

package projects_test

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"strait/internal/crypto"
	"strait/internal/crypto/keyprovidertest"
	"strait/internal/crypto/kmsfake"
	"strait/internal/projects"
	"strait/internal/testutil"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sealedColumn is a scratch table shaped like a "_sealed" column with its key
// version beside it.
type sealedColumn struct {
	db *testutil.TestDB
}

func newSealedColumn(t *testing.T) sealedColumn {
	t.Helper()
	db, err := testutil.SetupSharedTestDB(t.Context(), "../../migrations", "projects-seal")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	_, err = db.Pool.Exec(t.Context(), `
		CREATE TABLE seal_contract_values (
			name         text PRIMARY KEY,
			value_sealed bytea NOT NULL,
			key_version  text NOT NULL
		)`)
	require.NoError(t, err)
	return sealedColumn{db: db}
}

func (c sealedColumn) store(t *testing.T, name string, sealed projects.Sealed) {
	t.Helper()
	encoded, err := sealed.MarshalBinary()
	require.NoError(t, err)
	_, err = c.db.Pool.Exec(t.Context(),
		`INSERT INTO seal_contract_values (name, value_sealed, key_version) VALUES ($1, $2, $3)`,
		name, encoded, sealed.KeyVersion)
	require.NoError(t, err)
}

func (c sealedColumn) load(t *testing.T, name string) projects.Sealed {
	t.Helper()
	var encoded []byte
	var keyVersion string
	require.NoError(t, c.db.Pool.QueryRow(t.Context(),
		`SELECT value_sealed, key_version FROM seal_contract_values WHERE name = $1`, name).Scan(&encoded, &keyVersion))
	sealed, err := projects.ParseSealed(encoded)
	require.NoError(t, err)
	require.Equal(t, keyVersion, sealed.KeyVersion)
	return sealed
}

// dump returns every stored byte, as a database dump would hold it.
func (c sealedColumn) dump(t *testing.T) string {
	t.Helper()
	var text string
	require.NoError(t, c.db.Pool.QueryRow(t.Context(), `
		SELECT string_agg(name || encode(value_sealed, 'escape') || encode(value_sealed, 'hex') || key_version, '')
		FROM seal_contract_values`).Scan(&text))
	return text
}

// recordingKeys remembers every plaintext data key a provider handed out.
type recordingKeys struct {
	crypto.KeyProvider
	dataKeys [][]byte
}

func (r *recordingKeys) NewDataKey(ctx context.Context, scope crypto.KeyScope) (crypto.DataKey, error) {
	dataKey, err := r.KeyProvider.NewDataKey(ctx, scope)
	if err == nil {
		r.dataKeys = append(r.dataKeys, dataKey.Plaintext.Reveal())
	}
	return dataKey, err
}

func TestSealContract(t *testing.T) {
	t.Parallel()
	column := newSealedColumn(t)

	for _, harness := range keyprovidertest.Harnesses() {
		keyprovidertest.Run(t, harness)

		keys := &recordingKeys{KeyProvider: harness.New(t)}
		sealer := projects.NewSealer(keys, fastRetry(), projects.WithSealLogger(slog.New(slog.DiscardHandler)))

		t.Run("PROJ-058 "+harness.Name+" leaves no usable key in the database", func(t *testing.T) {
			plaintexts := map[string]string{
				harness.Name + "/first":  "canary-first-secret-value",
				harness.Name + "/second": "canary-first-secret-value",
				harness.Name + "/third":  "canary-third-secret-value",
			}
			for name, plain := range plaintexts {
				sealed, err := sealer.Seal(t.Context(), sealScope, []byte(plain))
				require.NoError(t, err)
				column.store(t, name, sealed)
			}

			require.Len(t, keys.dataKeys, len(plaintexts))
			assert.NotEqual(t, keys.dataKeys[0], keys.dataKeys[1])
			assert.NotEqual(t, keys.dataKeys[1], keys.dataKeys[2])
			assert.NotEqual(t, keys.dataKeys[0], keys.dataKeys[2])

			dump := column.dump(t)
			for name, plain := range plaintexts {
				assert.NotContains(t, dump, plain, name)
				got, err := sealer.Open(t.Context(), sealScope, column.load(t, name))
				require.NoError(t, err, name)
				assert.Equal(t, plain, string(got), name)
			}
			var stored []byte
			require.NoError(t, column.db.Pool.QueryRow(t.Context(),
				`SELECT string_agg(value_sealed, ''::bytea) FROM seal_contract_values`).Scan(&stored))
			for _, dataKey := range keys.dataKeys {
				assert.NotContains(t, string(stored), string(dataKey))
			}
		})
	}
}

func TestSealEnvironmentIsolation(t *testing.T) {
	t.Parallel()
	fake := kmsfake.New()
	t.Cleanup(fake.Close)
	keyA, keyB := fake.CreateKey(), fake.CreateKey()
	keys, err := crypto.NewKMSKeyProvider(fake.Client(), crypto.KMSKeys{
		Default:       fake.CreateKey(),
		ByEnvironment: map[string]string{"environment-a": keyA, "environment-b": keyB},
	})
	require.NoError(t, err)
	sealer := projects.NewSealer(keys, fastRetry())
	column := newSealedColumn(t)

	scopeA := projects.Scope{ProjectID: "project-a", EnvironmentID: "environment-a"}
	scopeB := projects.Scope{ProjectID: "project-a", EnvironmentID: "environment-b"}
	sealed, err := sealer.Seal(t.Context(), scopeA, []byte("only for a"))
	require.NoError(t, err)
	column.store(t, "isolation", sealed)

	t.Run("PROJ-060 environment A's value is wrapped by environment A's key", func(t *testing.T) {
		assert.Equal(t, keyA, column.load(t, "isolation").KeyID)
	})

	t.Run("PROJ-060 environment B cannot open it", func(t *testing.T) {
		got, err := sealer.Open(t.Context(), scopeB, column.load(t, "isolation"))
		require.ErrorIs(t, err, projects.ErrSealedInvalid)
		assert.Nil(t, got)
	})

	t.Run("PROJ-060 pointing the envelope at environment B's key does not open it", func(t *testing.T) {
		moved := column.load(t, "isolation")
		moved.KeyID = keyB
		for _, scope := range []projects.Scope{scopeA, scopeB} {
			got, err := sealer.Open(t.Context(), scope, moved)
			require.ErrorIs(t, err, projects.ErrSealedInvalid)
			assert.Nil(t, got)
		}
	})

	t.Run("PROJ-060 another project cannot open it", func(t *testing.T) {
		got, err := sealer.Open(t.Context(),
			projects.Scope{ProjectID: "project-b", EnvironmentID: "environment-a"}, column.load(t, "isolation"))
		require.ErrorIs(t, err, projects.ErrSealedInvalid)
		assert.Nil(t, got)
	})
}

func TestSealOpenUnavailable(t *testing.T) {
	t.Parallel()
	column := newSealedColumn(t)

	for name, tc := range map[string]struct {
		breakStore func(fake *kmsfake.Server, arn string)
		cause      error
	}{
		"the key store is down": {
			breakStore: func(f *kmsfake.Server, _ string) { f.Fail("KMSInternalException", -1) },
			cause:      crypto.ErrKeyStoreUnavailable,
		},
		"the key is disabled": {
			breakStore: func(f *kmsfake.Server, arn string) { f.Disable(arn) },
			cause:      crypto.ErrKeyDisabled,
		},
		"the key is deleted": {
			breakStore: func(f *kmsfake.Server, arn string) { f.Delete(arn) },
			cause:      crypto.ErrKeyDeleted,
		},
	} {
		t.Run("PROJ-062 when "+name+" a stored value does not open", func(t *testing.T) {
			fake := kmsfake.New()
			t.Cleanup(fake.Close)
			arn := fake.CreateKey()
			keys, err := crypto.NewKMSKeyProvider(fake.Client(), crypto.KMSKeys{Default: arn})
			require.NoError(t, err)
			sealer := projects.NewSealer(keys, fastRetry(), projects.WithSealLogger(slog.New(slog.DiscardHandler)))
			sealed, err := sealer.Seal(t.Context(), sealScope, []byte("needed by a run"))
			require.NoError(t, err)
			column.store(t, name, sealed)

			tc.breakStore(fake, arn)
			got, err := sealer.Open(t.Context(), sealScope, column.load(t, name))

			require.ErrorIs(t, err, projects.ErrOpenUnavailable)
			require.ErrorIs(t, err, tc.cause)
			assert.Nil(t, got)
		})
	}
}

// TestSealAgainstKMSEndpoint repeats the main rows against a real KMS API, such
// as LocalStack. It runs only when STRAIT_TEST_KMS_ENDPOINT is set.
func TestSealAgainstKMSEndpoint(t *testing.T) {
	endpoint := os.Getenv("STRAIT_TEST_KMS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set STRAIT_TEST_KMS_ENDPOINT to run against a KMS endpoint")
	}
	client := kms.New(kms.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})
	created, err := client.CreateKey(t.Context(), &kms.CreateKeyInput{})
	require.NoError(t, err)
	keys, err := crypto.NewKMSKeyProvider(client, crypto.KMSKeys{Default: aws.ToString(created.KeyMetadata.Arn)})
	require.NoError(t, err)
	sealer := projects.NewSealer(keys)
	sealed, err := sealer.Seal(t.Context(), sealScope, []byte("real endpoint"))
	require.NoError(t, err)

	t.Run("PROJ-064 a sealed value opens", func(t *testing.T) {
		got, err := sealer.Open(t.Context(), sealScope, sealed)
		require.NoError(t, err)
		assert.Equal(t, "real endpoint", string(got))
	})

	t.Run("PROJ-064 another scope cannot open it", func(t *testing.T) {
		_, err := sealer.Open(t.Context(), projects.Scope{ProjectID: "project-b"}, sealed)
		require.ErrorIs(t, err, projects.ErrSealedInvalid)
	})

	t.Run("PROJ-064 a disabled key stops sealing and opening", func(t *testing.T) {
		_, err := client.DisableKey(t.Context(), &kms.DisableKeyInput{KeyId: created.KeyMetadata.KeyId})
		require.NoError(t, err)

		_, err = sealer.Seal(t.Context(), sealScope, []byte("v"))
		require.ErrorIs(t, err, projects.ErrSealUnavailable)
		_, err = sealer.Open(t.Context(), sealScope, sealed)
		require.ErrorIs(t, err, projects.ErrOpenUnavailable)
	})
}
