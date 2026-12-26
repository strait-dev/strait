package rest

import (
	"context"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/config"
)

const workerJobCacheNamespace = "worker_job"

func newWorkerJobBarrier(ttl time.Duration, rdb redis.Cmdable) *straitcache.Tier[string, struct{}] {
	if ttl <= 0 || rdb == nil {
		return nil
	}
	l2 := straitcache.NewRedisL2[string, struct{}](straitcache.RedisL2Config[string, struct{}]{
		Client:    rdb,
		Namespace: workerJobCacheNamespace,
	})
	if l2 == nil {
		return nil
	}
	return straitcache.NewTier[string, struct{}](straitcache.TierConfig[string, struct{}]{
		Name:        workerJobCacheNamespace,
		L2:          l2,
		Consistency: straitcache.Strong,
		TTL:         ttl,
		DisableL1:   true,
	})
}

func workerJobBarrierTTL(cfg *config.Config) time.Duration {
	if cfg == nil {
		return 0
	}
	return cfg.JobCacheTTL
}

func (s *Server) invalidateWorkerJobCache(ctx context.Context, jobID string, version int64) {
	if s == nil || jobID == "" {
		return
	}
	if version <= 0 {
		version = time.Now().UnixNano()
	}
	if s.apiJobCache != nil {
		s.apiJobCache.Invalidate(ctx, jobID, version)
	}
	if s.workerJobBarrier != nil {
		if err := s.workerJobBarrier.StrongInvalidate(
			ctx,
			strongCachePolicy(workerJobCacheNamespace),
			jobID,
			jobID,
			cacheVersionBarrier(version),
			s.cacheBus,
		); err != nil {
			slog.Error("worker job cache: invalidation incomplete",
				fieldJobID, jobID, fieldError, err)
		}
		return
	}
	if s.cacheBus != nil {
		if err := s.cacheBus.PublishInvalidate(ctx, workerJobCacheNamespace, jobID, version); err != nil {
			slog.Error("worker job cache: invalidation broadcast failed",
				fieldJobID, jobID, fieldError, err)
		}
	}
}
