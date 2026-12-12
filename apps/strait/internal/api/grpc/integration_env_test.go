//go:build integration

package grpc

import (
	"context"
	"log"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/testutil"
	"strait/internal/testutil/leakcheck"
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
