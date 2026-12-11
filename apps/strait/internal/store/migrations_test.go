package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func TestDB068MigrationsUseADirectConnection(t *testing.T) {
	t.Parallel()

	pooled := map[string]string{
		"pgbouncer port in a url":        "postgres://u:s3cretpw@db.invalid:6432/strait?sslmode=require",
		"supabase pooler port in a url":  "postgres://u:s3cretpw@db.invalid:6543/strait?sslmode=require",
		"pooler port in a keyword dsn":   "host=db.invalid port=6432 user=u password=s3cretpw dbname=strait",
		"pooler port on a fallback host": "postgres://u:s3cretpw@a.invalid:5432,b.invalid:6432/strait?sslmode=require",
	}
	for name, databaseURL := range pooled {
		t.Run("DB-068 "+name+" is rejected without leaking the password", func(t *testing.T) {
			t.Parallel()

			err := store.CheckMigrationDatabaseURL(databaseURL)

			require.ErrorIs(t, err, store.ErrMigrationPooler)
			assert.NotContains(t, err.Error(), "s3cretpw")
		})
	}

	for name, databaseURL := range map[string]string{
		"the default port":      "postgres://u:p@db.invalid/strait?sslmode=require",
		"port 5432":             "postgres://u:p@db.invalid:5432/strait?sslmode=require",
		"another explicit port": "postgres://u:p@db.invalid:15432/strait?sslmode=require",
	} {
		t.Run("DB-068 "+name+" is a direct connection", func(t *testing.T) {
			t.Parallel()

			assert.NoError(t, store.CheckMigrationDatabaseURL(databaseURL))
		})
	}

	// The host does not resolve, so any attempt to reach the server would fail
	// with a connection error instead of the pooler error.
	const unreachablePooler = "postgres://u:p@db.invalid:6432/strait?sslmode=require"
	for _, mode := range []string{store.MigrationModeAuto, store.MigrationModeValidate} {
		t.Run("DB-068 "+mode+" mode refuses a pooler before connecting", func(t *testing.T) {
			t.Parallel()

			err := store.RunMigrations(context.Background(), store.MigrationOptions{DatabaseURL: unreachablePooler, Mode: mode})

			require.ErrorIs(t, err, store.ErrMigrationPooler)
		})
	}

	t.Run("DB-068 manual mode runs no migration, so a pooler url passes", func(t *testing.T) {
		t.Parallel()

		err := store.RunMigrations(context.Background(), store.MigrationOptions{DatabaseURL: unreachablePooler, Mode: store.MigrationModeManual})

		assert.NoError(t, err)
	})
}
