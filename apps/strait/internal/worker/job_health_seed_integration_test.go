//go:build integration

package worker_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// seedJobHealthReadModel fills whatever the health lookup reads beyond runs.
func seedJobHealthReadModel(tb testing.TB, ctx context.Context, pool *pgxpool.Pool) {
	tb.Helper()
	require.NoError(tb, testutil.RollUpRuns(ctx, pool))
}
