//go:build integration

package pgtuning_test

import (
	"bytes"
	"context"
	"log"
	"log/slog"
	"os"
	"testing"

	"strait/internal/pgtuning"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	var err error
	testDB, err = testutil.SetupSharedTestDB(context.Background(), "../../migrations", "pgtuning")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	testDB.Cleanup(context.Background())
	os.Exit(code)
}

func readSettings(ctx context.Context, names []string) ([]pgtuning.Observed, error) {
	settings, err := store.New(testDB.Pool).PostgresSettings(ctx, names)
	if err != nil {
		return nil, err
	}
	observed := make([]pgtuning.Observed, len(settings))
	for i, s := range settings {
		observed[i] = pgtuning.Observed{Name: s.Name, Setting: s.Setting, Unit: s.Unit, Shown: s.Shown}
	}
	return observed, nil
}

func TestCheckAgainstTestDatabase(t *testing.T) {
	ctx := context.Background()

	t.Run("PGTUNE-050 the test database runs on the recommended settings except fsync and the hardware ones", func(t *testing.T) {
		observed, err := readSettings(ctx, pgtuning.Names())
		require.NoError(t, err)
		deviations := pgtuning.Check(observed)

		var warned []string
		for _, d := range deviations {
			if d.Setting.Level == pgtuning.Warn {
				warned = append(warned, d.Setting.Name)
			}
		}
		assert.Equal(t, []string{"fsync"}, warned,
			"tests run as production does, with the flush to disk the one setting left off")
	})

	t.Run("PGTUNE-051 the check logs a differing setting with its reason and does not fail", func(t *testing.T) {
		var out bytes.Buffer
		pgtuning.Log(ctx, readSettings, slog.New(slog.NewTextHandler(&out, nil)))
		assert.Contains(t, out.String(), "setting=fsync")
		assert.Contains(t, out.String(), "postgres settings checked")
	})
}
