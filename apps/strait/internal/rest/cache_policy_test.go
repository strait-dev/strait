//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestAPIStrongCacheConstructorsRegisterRuntimeNamespaces(t *testing.T) {
	t.Parallel()

	registry := straitcache.NewRegistry(straitcache.RegistryConfig{Origin: "api-test"})
	deps, cleanup := newTestRedisCacheDeps(t, registry)
	t.Cleanup(cleanup)

	_ = newAPIKeyCache(time.Minute, deps)
	_ = newPermissionCache(time.Minute, deps)
	_ = newQuotaCache(time.Minute, func(context.Context, string) (*store.ProjectQuota, error) {
		return nil, nil
	}, deps)
	_ = newAPIJobCache(time.Minute, func(context.Context, string) (*domain.Job, error) {
		return nil, nil
	}, deps)
	_ = newJobDependencyCache(time.Minute, deps)

	assertRegisteredNamespaces(t, registry, []string{
		apiKeyAuthCacheNamespace,
		permissionCacheNamespace,
		permissionProjectCacheNamespace,
		quotaCacheNamespace,
		apiJobCacheNamespace,
		jobDependencyCacheNamespace,
	})
}

func assertRegisteredNamespaces(t *testing.T, registry *straitcache.Registry, expected []string) {
	t.Helper()

	registered := make(map[string]struct{}, len(registry.RegisteredNamespaces()))
	for _, namespace := range registry.RegisteredNamespaces() {
		registered[namespace] = struct{}{}
	}
	for _, namespace := range expected {
		if _, ok := registered[namespace]; !ok {
			require.Failf(t, "test failure",

				"cache namespace %s was not registered; registered namespaces: %v", namespace, registry.RegisteredNamespaces())
		}
	}
}
