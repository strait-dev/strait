package main

import "time"

// poolWaits is what a connection pool has counted since it opened.
type poolWaits struct {
	acquires int64
	waited   time.Duration
	// full says every connection is in use now.
	full bool
	// open is how many connections the pool has, or is opening, of the limit it may.
	open, limit int32
}

// workerPressure says whether the executor waits too long for its connections. It judges the mean
// wait of the acquires since the last time it was asked. How many connections are in use at one
// instant says little: the dispatch pool is small and every claim and completion is short, so a
// pool that serves all of them at once is often full for a moment and keeps nobody waiting.
// The wait for a connection the pool is opening counts among the acquires too, so a check in which
// the pool grew, or still could, reports no pressure.
type workerPressure struct {
	read      func() poolWaits
	threshold time.Duration
	last      poolWaits
}

// high reports the pressure since the last call. It is for one caller.
func (p *workerPressure) high() bool {
	if p == nil {
		return false
	}
	now := p.read()
	acquires, waited := now.acquires-p.last.acquires, now.waited-p.last.waited
	growing := now.open < now.limit || now.open > p.last.open
	p.last = now
	if acquires <= 0 {
		// Nobody got a connection: either nobody asked, or the whole pool is stuck.
		return now.full
	}
	return !growing && waited/time.Duration(acquires) > p.threshold
}
