//go:build loadtest

package loadtest

import (
	"cmp"
	"slices"
	"time"
)

// heartbeatClockSlack is how much earlier than it was sent a heartbeat may seem to arrive, because
// the clocks of two machines were compared over a network.
const heartbeatClockSlack = 5 * time.Millisecond

// HeartbeatProbe measures how long a heartbeat takes to reach the database: it compares when the
// probed workers sent their heartbeats with when their stored leases moved. It is for one goroutine.
type HeartbeatProbe struct {
	sent   map[string][]int64
	stored map[string][]storedHeartbeat
	last   time.Time
}

// storedHeartbeat is one value a worker's row had.
type storedHeartbeat struct {
	// at is when the gateway received the heartbeat, and seen when a read first found it stored.
	at, seen time.Time
}

// HeartbeatLag is the lag of one heartbeat.
type HeartbeatLag struct {
	// Received is from the send to the gateway's receive loop. Stored is from the send to the
	// first read that found it in the database.
	Received, Stored time.Duration
}

// NewHeartbeatProbe returns an empty probe.
func NewHeartbeatProbe() *HeartbeatProbe {
	return &HeartbeatProbe{sent: map[string][]int64{}, stored: map[string][]storedHeartbeat{}}
}

// Sent adds heartbeats the workers sent.
func (p *HeartbeatProbe) Sent(beats []FleetBeat) {
	for _, b := range beats {
		p.sent[b.Worker] = append(p.sent[b.Worker], b.At)
	}
}

// Stored adds one read of a worker's row: the heartbeat it holds, and when it was read.
func (p *HeartbeatProbe) Stored(worker string, at, seen time.Time) {
	p.last = seen
	rows := p.stored[worker]
	if len(rows) > 0 && !at.After(rows[len(rows)-1].at) {
		return
	}
	p.stored[worker] = append(rows, storedHeartbeat{at: at, seen: seen})
}

// Lags returns the lag of every heartbeat sent in [from, to). One that was never found stored counts
// with the time up to the last read, so it cannot hide; missing is how many there were.
func (p *HeartbeatProbe) Lags(from, to time.Time) (lags []HeartbeatLag, missing int) {
	for worker, beats := range p.sent {
		rows := p.stored[worker]
		for _, nanos := range beats {
			sent := time.Unix(0, nanos)
			if sent.Before(from) || !sent.Before(to) {
				continue
			}
			i, _ := slices.BinarySearchFunc(rows, sent.Add(-heartbeatClockSlack), func(row storedHeartbeat, at time.Time) int {
				return cmp.Compare(row.at.UnixNano(), at.UnixNano())
			})
			if i == len(rows) {
				missing++
				waited := max(p.last.Sub(sent), 0)
				lags = append(lags, HeartbeatLag{Received: waited, Stored: waited})
				continue
			}
			lags = append(lags, HeartbeatLag{Received: max(rows[i].at.Sub(sent), 0), Stored: max(rows[i].seen.Sub(sent), 0)})
		}
	}
	return lags, missing
}
