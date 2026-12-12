package main

import (
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
)

// poolWaits is what a connection pool has counted since it opened.
type poolWaits struct {
	acquires int64
	waited   time.Duration
	// full says every connection is in use now.
	full bool
}

// workerPressure says whether the executor waits too long for its connections. It judges the mean
// wait of the acquires since the last time it was asked. How many connections are in use at one
// instant says little: the dispatch pool is small and every claim and completion is short, so a
// pool that serves all of them at once is often full for a moment and keeps nobody waiting.
type workerPressure struct {
	read      func() poolWaits
	threshold time.Duration
	last      poolWaits
}

// newWorkerPressure watches pool against DB_BACKPRESSURE_ACQUIRE_WAIT_THRESHOLD, the wait past
// which the API sheds requests too. It is nil, which never reports pressure, when there is no pool
// or no threshold.
func newWorkerPressure(pool *pgxpool.Pool, cfg *config.Config) *workerPressure {
	if pool == nil || cfg == nil || cfg.DBBackpressureDisabled || cfg.DBBackpressureAcquireWaitThreshold <= 0 {
		return nil
	}
	return &workerPressure{
		threshold: cfg.DBBackpressureAcquireWaitThreshold,
		read: func() poolWaits {
			stat := pool.Stat()
			return poolWaits{
				acquires: stat.AcquireCount(),
				waited:   stat.AcquireDuration(),
				full:     stat.AcquiredConns() >= stat.MaxConns(),
			}
		},
	}
}

// high reports the pressure since the last call. It is for one caller.
func (p *workerPressure) high() bool {
	if p == nil {
		return false
	}
	now := p.read()
	acquires, waited := now.acquires-p.last.acquires, now.waited-p.last.waited
	p.last = now
	if acquires <= 0 {
		// Nobody got a connection: either nobody asked, or the whole pool is stuck.
		return now.full
	}
	return waited/time.Duration(acquires) > p.threshold
}
