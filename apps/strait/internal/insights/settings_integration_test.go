//go:build integration

package insights_test

import (
	"context"
	"log"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/insights"
	"strait/internal/testutil"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	testDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "insights")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	testDB.Cleanup(ctx)
	os.Exit(code)
}

func TestPgStore_AnomalySettings(t *testing.T) {
	ctx := t.Context()
	store := insights.NewPgStore(testDB.Pool)

	t.Run("INS-074 an org that set nothing has no row", func(t *testing.T) {
		_, ok, err := store.GetAnomalySettings(ctx, uuid.NewString())
		require.NoError(t, err)
		assert.False(t, ok)
	})

	t.Run("INS-074 the floor starts at one dollar and an omitted one is kept", func(t *testing.T) {
		org := uuid.NewString()
		read := func() insights.AnomalyConfig {
			cfg, ok, err := store.GetAnomalySettings(ctx, org)
			require.NoError(t, err)
			require.True(t, ok)
			return cfg
		}

		require.NoError(t, store.SetAnomalySettings(ctx, org, 2, 8, nil))
		assert.Equal(t, insights.AnomalyConfig{WarningThreshold: 2, CriticalThreshold: 8, MinAmountMicroUSD: 1_000_000}, read())

		require.NoError(t, store.SetAnomalySettings(ctx, org, 2, 8, new(int64(0))))
		assert.Zero(t, read().MinAmountMicroUSD)

		require.NoError(t, store.SetAnomalySettings(ctx, org, 4, 12, nil))
		assert.Equal(t, insights.AnomalyConfig{WarningThreshold: 4, CriticalThreshold: 12}, read())
	})

	t.Run("INS-074 the table refuses a floor outside its range", func(t *testing.T) {
		for _, floor := range []int64{-1, insights.MaxAnomalyMinAmountMicroUSD + 1} {
			require.Error(t, store.SetAnomalySettings(ctx, uuid.NewString(), 2, 8, new(floor)), floor)
		}
	})
}
