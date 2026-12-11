//go:build integration

package grpc

import (
	"context"
	"log"
	"os"
	"testing"

	"strait/internal/testutil/leakcheck"

	"go.uber.org/goleak"

	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

var grpcTestEnv *testutil.TestEnv

func TestMain(m *testing.M) {
	ctx := context.Background()

	var err error
	grpcTestEnv, err = testutil.SetupSharedTestEnv(ctx, "../../../migrations", "api-grpc")
	if err != nil {
		log.Fatalf("setup grpc test env: %v", err)
	}

	code := m.Run()
	grpcTestEnv.Cleanup(ctx)
	os.Exit(leakcheck.Verify(code,
		goleak.IgnoreAnyFunction("github.com/redis/go-redis/v9/maintnotifications.(*CircuitBreakerManager).cleanupLoop"),
	))
}

func cleanIntegrationEnv(t *testing.T, ctx context.Context) *testutil.TestEnv {
	t.Helper()
	require.NotNil(t,

		grpcTestEnv,
	)
	require.NoError(t,

		grpcTestEnv.
			Clean(ctx))

	return grpcTestEnv
}
