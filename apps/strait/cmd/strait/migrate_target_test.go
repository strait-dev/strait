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
