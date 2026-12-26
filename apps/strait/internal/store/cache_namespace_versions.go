package store

import (
	"context"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel"
)

var cacheKeyEscaper = strings.NewReplacer("\\", "\\\\", "\x00", "\\0")

// storedCacheKey is the form of a cache key that the namespace table holds. A
// cache key may join its parts with a NUL byte, which Postgres refuses in text.
// A backslash escapes the NUL byte (as "\0") and itself, so two different
// keys never store the same text and a key without either byte is stored as it
// is.
func storedCacheKey(key string) string {
	return cacheKeyEscaper.Replace(key)
}

func (q *Queries) BumpCacheNamespaceVersion(ctx context.Context, namespace, cacheKey string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BumpCacheNamespaceVersion")
	defer span.End()

	var version int64
	err := q.db.QueryRow(ctx, `
		INSERT INTO cache_namespace_versions (namespace, cache_key, version)
		VALUES ($1, $2, 1)
		ON CONFLICT (namespace, cache_key)
		DO UPDATE SET version = cache_namespace_versions.version + 1, updated_at = NOW()
		RETURNING version`, namespace, storedCacheKey(cacheKey)).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("bump cache namespace version: %w", err)
	}
	return version, nil
}

func (q *Queries) GetCacheNamespaceVersion(ctx context.Context, namespace, cacheKey string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCacheNamespaceVersion")
	defer span.End()

	var version int64
	err := q.db.QueryRow(ctx, `
		SELECT version
		FROM cache_namespace_versions
		WHERE namespace = $1 AND cache_key = $2`, namespace, storedCacheKey(cacheKey)).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("get cache namespace version: %w", err)
	}
	return version, nil
}

func (q *Queries) EnsureCacheNamespaceVersion(ctx context.Context, namespace, cacheKey string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnsureCacheNamespaceVersion")
	defer span.End()

	var version int64
	err := q.db.QueryRow(ctx, `
		INSERT INTO cache_namespace_versions (namespace, cache_key, version)
		VALUES ($1, $2, 1)
		ON CONFLICT (namespace, cache_key)
		DO UPDATE SET updated_at = cache_namespace_versions.updated_at
		RETURNING version`, namespace, storedCacheKey(cacheKey)).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("ensure cache namespace version: %w", err)
	}
	return version, nil
}
