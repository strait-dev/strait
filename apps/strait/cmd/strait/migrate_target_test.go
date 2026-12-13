package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/migrations"
)

func TestDB068MigrateCommandRefusesAPooler(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:p@db.invalid:6432/strait?sslmode=require")
	t.Setenv("STRAIT_ENV", "production")

	m, err := openMigratorFromEnv(context.Background())

	require.ErrorIs(t, err, store.ErrMigrationPooler)
	assert.Nil(t, m)
}

// DB-163: the migrate command connects where the server does. Behind a pooler that is
// DATABASE_DIRECT_URL, held to the same rules.
func TestMigrateCommandUsesTheDirectURL(t *testing.T) {
	const pooled = "postgres://u:p@db.invalid:6432/strait?sslmode=require"
	t.Setenv("STRAIT_ENV", "production")
	t.Setenv("DATABASE_URL", pooled)

	t.Run("DB-163 the direct URL wins", func(t *testing.T) {
		const direct = "postgres://u:p@db.invalid:5432/strait?sslmode=require"
		t.Setenv("DATABASE_DIRECT_URL", direct)
		field, databaseURL := migrationURLFromEnv()
		assert.Equal(t, "DATABASE_DIRECT_URL", field)
		assert.Equal(t, direct, databaseURL)
	})
	t.Run("DB-163 a direct URL on a pooler port is refused", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "postgres://u:p@db.invalid:5432/strait?sslmode=require")
		t.Setenv("DATABASE_DIRECT_URL", pooled)
		_, err := openMigratorFromEnv(context.Background())
		require.ErrorIs(t, err, store.ErrMigrationPooler)
	})
	t.Run("DB-163 a direct URL that allows plaintext is refused by its name", func(t *testing.T) {
		t.Setenv("DATABASE_DIRECT_URL", "postgres://u:p@db.invalid:5432/strait")
		_, err := openMigratorFromEnv(context.Background())
		require.ErrorContains(t, err, "DATABASE_DIRECT_URL")
	})
}

// migrate create must number a new pair after the last embedded migration, not
// after the frozen v1 files under migrations/v1.
func TestMigrateCreateNumbersAfterTheEmbeddedHistory(t *testing.T) {
	t.Parallel()

	files, err := store.MigrationFiles(migrations.FS)
	require.NoError(t, err)
	require.NotEmpty(t, files)
	dir := filepath.Join("..", "..", "migrations")
	_, err = os.Stat(filepath.Join(dir, "v1"))
	require.NoError(t, err)

	next, err := nextMigrationVersion(dir)

	require.NoError(t, err)
	assert.Equal(t, int(files[len(files)-1].Version)+1, next)
}
