//go:build integration || crash

package testutil

import (
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func reuseRequest(t *testing.T, kind string) *testcontainers.GenericContainerRequest {
	t.Helper()
	req := &testcontainers.GenericContainerRequest{}
	if err := sharedContainerReuse(kind).Customize(req); err != nil {
		t.Fatalf("customize the request: %v", err)
	}
	return req
}

// TestDUR327_ASharedContainerIsReusedOnlyWhenRyukIsOff pins when the shared test containers are
// found by name. Ryuk removes a container about ten seconds after the process that created it
// exits, so a later run that reuses it loses its database in the middle of the run ("terminating
// connection due to unexpected postmaster exit"). Reuse is safe only when persistence has turned
// Ryuk off.
func TestDUR327_ASharedContainerIsReusedOnlyWhenRyukIsOff(t *testing.T) {
	t.Run("DUR-327 without persistence each process starts its own container", func(t *testing.T) {
		t.Setenv("STRAIT_TEST_PERSIST_CONTAINERS", "")
		for _, kind := range []string{"postgres", "redis"} {
			req := reuseRequest(t, kind)
			if req.Reuse || req.Name != "" {
				t.Fatalf("a run that leaves Ryuk on reused the %s container by name %q", kind, req.Name)
			}
		}
	})

	t.Run("DUR-327 with persistence the containers are found by name", func(t *testing.T) {
		t.Setenv("STRAIT_TEST_PERSIST_CONTAINERS", "1")
		for _, kind := range []string{"postgres", "redis"} {
			req := reuseRequest(t, kind)
			if !req.Reuse || req.Name != sharedContainerName(kind) {
				t.Fatalf("a persistent run did not reuse its %s container by name: reuse=%v name=%q", kind, req.Reuse, req.Name)
			}
		}
	})
}
