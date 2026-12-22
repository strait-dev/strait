package rest

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"strait/internal/store"
)

// dbSlot is the place of one request at the admission gate of its pool. A trigger takes its slot with
// its first statement. The gate admits any other request before anything is known about it; a write that
// sends a body then lends its slot back until its first statement. So what a request waits for (its body,
// authentication, the caches) keeps no other request out.
type dbSlot struct {
	gate   *poolGate
	class  dbAdmissionClass
	record func(context.Context, dbAdmissionVerdict)

	mu     sync.Mutex
	ticket *dbAdmissionTicket
	// left is set once the request needs no slot any more, whatever it still does.
	left bool
}

type dbSlotContextKey struct{}

// dbSlotFrom returns the slot of the request, or nil when no gate guards it.
func dbSlotFrom(ctx context.Context) *dbSlot {
	slot, _ := ctx.Value(dbSlotContextKey{}).(*dbSlot)
	return slot
}

// lend gives the slot back until take. The time it was held is no measure of how long the database
// keeps one, so it does not count in the estimate of how fast the line moves.
func (s *dbSlot) lend() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ticket.withdraw()
	s.ticket = nil
}

// leave gives the slot back for good.
func (s *dbSlot) leave() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ticket.Release()
	s.ticket, s.left = nil, true
}

// take waits for a slot, unless the request holds one or has left. The caller runs giveBack when its
// database work is over.
func (s *dbSlot) take(ctx context.Context) (giveBack func(), err error) {
	if s == nil || !s.wants() {
		return func() {}, nil
	}
	ticket, verdict := s.gate.admission.acquire(ctx, s.class)
	s.record(ctx, verdict)
	if !verdict.Admitted {
		if verdict.Reason == dbBackpressureReasonCanceled {
			return nil, ctx.Err()
		}
		return nil, &dbShedError{pool: s.gate.pool, class: s.class, verdict: verdict}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ticket = ticket
	return ticket.Release, nil
}

func (s *dbSlot) wants() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ticket == nil && !s.left
}

// dbShedError is a request that the admission gate refused after it had started.
type dbShedError struct {
	pool    store.PoolClass
	class   dbAdmissionClass
	verdict dbAdmissionVerdict
}

func (e *dbShedError) Error() string {
	return "database admission refused the request: " + string(e.verdict.Reason)
}

// refuseWithoutConnection answers a request whose transaction got no slot or no connection, so nothing
// of it was stored.
func refuseWithoutConnection(s *Server, w http.ResponseWriter, r *http.Request, err error) {
	if shed, ok := errors.AsType[*dbShedError](err); ok {
		s.shedForDatabase(w, r, shed.pool, shed.class, shed.verdict)
		return
	}
	if s.databaseAdmission429Enabled() && isRetryableDatabaseAdmissionError(err) {
		respondDatabaseAdmission429(w, r)
		return
	}
	respondServerError(w, r, "security context initialization failed", err)
}
