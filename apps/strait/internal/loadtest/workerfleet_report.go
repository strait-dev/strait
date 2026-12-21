//go:build loadtest

package loadtest

import (
	"maps"
	"sync"
	"time"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// FleetReport is what happened to a fleet since the report before. Open is the only figure that is
// not a change.
type FleetReport struct {
	// Open is how many workers are connected now.
	Open       int   `json:"open"`
	Connects   int64 `json:"connects,omitempty"`
	Heartbeats int64 `json:"heartbeats,omitempty"`
	Results    int64 `json:"results,omitempty"`
	// Refused counts the connect attempts that failed, and Lost the streams that ended while the
	// fleet still ran, both by reason.
	Refused map[string]int64 `json:"refused,omitempty"`
	Lost    map[string]int64 `json:"lost,omitempty"`
	// ConnectTook is how long each connect took, from opening the stream to the connected message.
	ConnectTook []time.Duration   `json:"connect_took_ns,omitempty"`
	Assignments []FleetAssignment `json:"assignments,omitempty"`
	Beats       []FleetBeat       `json:"beats,omitempty"`
	// MostHeld is the most tasks one worker held at once, and OverSlots how many assignments reached a
	// worker that held all its slots already: the credit check of WRK-162, made where the credits are spent.
	MostHeld  int32 `json:"most_held,omitempty"`
	OverSlots int64 `json:"over_slots,omitempty"`
}

// FleetAssignment is one assignment as it reached a worker.
type FleetAssignment struct {
	ID    string `json:"id"`
	RunID string `json:"run_id"`
	// At is the unix nanosecond the worker had the message.
	At int64 `json:"at"`
}

// FleetBeat is one heartbeat of a probed worker.
type FleetBeat struct {
	Worker string `json:"worker"`
	// At is the unix nanosecond before the worker sent it.
	At int64 `json:"at"`
}

// fleetRecorder collects the report of a running fleet.
type fleetRecorder struct {
	mu   sync.Mutex
	next FleetReport
}

func newFleetRecorder() *fleetRecorder { return &fleetRecorder{} }

func (r *fleetRecorder) take() FleetReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	report := r.next
	r.next = FleetReport{Open: report.Open}
	return report
}

func (r *fleetRecorder) record(change func(*FleetReport)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	change(&r.next)
}

func (r *fleetRecorder) connected(took time.Duration) {
	r.record(func(n *FleetReport) {
		n.Open++
		n.Connects++
		n.ConnectTook = append(n.ConnectTook, took)
	})
}

func (r *fleetRecorder) left() { r.record(func(n *FleetReport) { n.Open-- }) }

func (r *fleetRecorder) refused(reason string) {
	r.record(func(n *FleetReport) { n.Refused = countReason(n.Refused, reason) })
}

func (r *fleetRecorder) disconnected(reason string) {
	r.record(func(n *FleetReport) { n.Lost = countReason(n.Lost, reason) })
}

func (r *fleetRecorder) answered() { r.record(func(n *FleetReport) { n.Results++ }) }

func (r *fleetRecorder) assigned(a *workerv1.TaskAssignment, at time.Time) {
	got := FleetAssignment{ID: a.GetAssignmentId(), RunID: a.GetRunId(), At: at.UnixNano()}
	r.record(func(n *FleetReport) { n.Assignments = append(n.Assignments, got) })
}

// holding records that a worker holds held tasks, of its slots, after an assignment reached it.
func (r *fleetRecorder) holding(held, slots int32) {
	r.record(func(n *FleetReport) {
		n.MostHeld = max(n.MostHeld, held)
		if held > slots {
			n.OverSlots++
		}
	})
}

func (r *fleetRecorder) beat(worker string, at time.Time, probed bool) {
	r.record(func(n *FleetReport) {
		n.Heartbeats++
		if probed {
			n.Beats = append(n.Beats, FleetBeat{Worker: worker, At: at.UnixNano()})
		}
	})
}

func countReason(counts map[string]int64, reason string) map[string]int64 {
	if counts == nil {
		counts = map[string]int64{}
	}
	counts[reason]++
	return counts
}

// add takes in the next report of one client. ahead is how far the client's clock is ahead of the
// reader's.
func (r *FleetReport) add(next *FleetReport, ahead time.Duration) {
	r.Connects += next.Connects
	r.Heartbeats += next.Heartbeats
	r.Results += next.Results
	r.MostHeld = max(r.MostHeld, next.MostHeld)
	r.OverSlots += next.OverSlots
	r.Refused = addCounts(r.Refused, next.Refused)
	r.Lost = addCounts(r.Lost, next.Lost)
	r.ConnectTook = append(r.ConnectTook, next.ConnectTook...)
	for _, a := range next.Assignments {
		a.At -= int64(ahead)
		r.Assignments = append(r.Assignments, a)
	}
	for _, b := range next.Beats {
		b.At -= int64(ahead)
		r.Beats = append(r.Beats, b)
	}
}

func addCounts(to, from map[string]int64) map[string]int64 {
	if to == nil {
		return maps.Clone(from)
	}
	for reason, n := range from {
		to[reason] += n
	}
	return to
}
