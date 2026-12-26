package logdrain

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// memoryStore is a DrainStore with the rules of the SQL: one lease per drain,
// writes only by the lease holder, and a stored batch end that a later claim
// keeps.
type memoryStore struct {
	mu      sync.Mutex
	drains  []domain.LogDrain
	feed    []memoryFeedRow
	events  map[string][]domain.RunEvent
	cursors map[string]*memoryCursor
	claims  int
	nextSeq int64
	// looks counts the calls to claim.
	looks int

	// fail names a call that returns its error: "claim", "list", "pin",
	// "advance", "defer", "record", "drop", "stop" or "sweep".
	fail map[string]error
	// delays are the delays of every deferral, in order.
	delays []time.Duration
	// expired is what a sweep reports.
	expired int64
	// dead is every batch of runs given up on, in order, with the cursor
	// position when it was recorded.
	dead []memoryDead
	// failingFor and overdue are what the next claims of a drain carry.
	failingFor map[string]time.Duration
	overdue    map[string]bool
	// answers are what the sends said, stops the stops and drops the ends of the
	// dropped batches, each in order.
	answers []domain.LogDrainAnswer
	stops   []domain.LogDrainStop
	drops   []int64
}

type memoryDead struct {
	domain.LogDrainDead

	cursorThen int64
}

type memoryFeedRow struct {
	seq       int64
	projectID string
	runID     string
}

type memoryCursor struct {
	last, upTo int64
	owner      string
	failures   int
	nextAt     time.Time
	servedAt   int
}

var _ DrainStore = (*memoryStore)(nil)

func newMemoryStore(drains ...domain.LogDrain) *memoryStore {
	return &memoryStore{
		drains:  drains,
		events:  map[string][]domain.RunEvent{},
		cursors: map[string]*memoryCursor{},
		fail:    map[string]error{},

		failingFor: map[string]time.Duration{},
		overdue:    map[string]bool{},
	}
}

func testDrain(id, projectID, endpoint string) domain.LogDrain {
	return domain.LogDrain{ID: id, ProjectID: projectID, EndpointURL: endpoint, Enabled: true}
}

func (m *memoryStore) ClaimLogDrains(
	_ context.Context, _ store.SystemScope, limit, batchRuns int, _, _ time.Duration,
) ([]domain.LogDrainClaim, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.looks++
	if err := m.fail["claim"]; err != nil {
		return nil, err
	}
	served := func(d domain.LogDrain) int {
		if c := m.cursors[d.ID]; c != nil {
			return c.servedAt
		}
		return 0
	}
	drains := slices.SortedStableFunc(slices.Values(m.drains), func(a, b domain.LogDrain) int {
		return cmp.Compare(served(a), served(b))
	})
	var claims []domain.LogDrainClaim
	for i := range drains {
		d := &drains[i]
		if !d.Enabled || len(claims) == limit {
			continue
		}
		c := m.cursors[d.ID]
		if c == nil {
			c = &memoryCursor{}
		}
		if c.owner != "" || c.nextAt.After(time.Now()) {
			continue
		}
		var pending []int64
		for _, row := range m.feed {
			if row.projectID == d.ProjectID && row.seq > c.last {
				pending = append(pending, row.seq)
			}
		}
		if len(pending) == 0 {
			continue
		}
		if c.upTo == 0 {
			c.upTo = pending[min(batchRuns, len(pending))-1]
		}
		m.claims++
		c.owner, c.servedAt = strconv.Itoa(m.claims), m.claims
		m.cursors[d.ID] = c
		claims = append(claims, domain.LogDrainClaim{
			Drain: *d, Token: c.owner, After: c.last, UpTo: c.upTo, Failures: c.failures,
			FailingFor: m.failingFor[d.ID], Overdue: m.overdue[d.ID],
		})
	}
	return claims, nil
}

func (m *memoryStore) ListLogDrainBatch(
	_ context.Context, _ store.SystemScope, claim domain.LogDrainClaim, limit int,
) ([]domain.LogDrainEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["list"]; err != nil {
		return nil, err
	}
	var out []domain.LogDrainEvent
	for _, row := range m.feed {
		if row.projectID != claim.Drain.ProjectID || row.seq <= claim.After || row.seq > claim.UpTo {
			continue
		}
		for i := range m.events[row.runID] {
			event := &m.events[row.runID][i]
			if len(out) == limit {
				return out, nil
			}
			out = append(out, domain.LogDrainEvent{Seq: row.seq, FedAt: time.Now(), Event: *event})
		}
	}
	return out, nil
}

func (m *memoryStore) PinLogDrainBatch(_ context.Context, claim domain.LogDrainClaim, upTo int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["pin"]; err != nil {
		return false, err
	}
	c := m.held(claim)
	if c == nil {
		return false, nil
	}
	c.upTo = upTo
	return true, nil
}

func (m *memoryStore) AdvanceLogDrain(_ context.Context, claim domain.LogDrainClaim, upTo int64, failures int, answer domain.LogDrainAnswer) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["advance"]; err != nil {
		return false, err
	}
	c := m.held(claim)
	if c == nil {
		return false, nil
	}
	m.answers = append(m.answers, answer)
	*c = memoryCursor{last: upTo, failures: failures, servedAt: c.servedAt}
	return true, nil
}

func (m *memoryStore) DeferLogDrain(_ context.Context, claim domain.LogDrainClaim, retry domain.LogDrainRetry) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["defer"]; err != nil {
		return false, err
	}
	c := m.held(claim)
	if c == nil {
		return false, nil
	}
	m.answers = append(m.answers, retry.Answer)
	m.delays = append(m.delays, retry.Delay)
	c.upTo, c.failures, c.owner, c.nextAt = retry.UpTo, retry.Failures, "", time.Now().Add(retry.Delay)
	return true, nil
}

func (m *memoryStore) RecordLogDrainDead(_ context.Context, _ store.SystemScope, claim domain.LogDrainClaim, dead domain.LogDrainDead) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["record"]; err != nil {
		return err
	}
	m.dead = append(m.dead, memoryDead{LogDrainDead: dead, cursorThen: m.cursors[claim.Drain.ID].last})
	return nil
}

func (m *memoryStore) DropOverdueLogDrainRuns(
	_ context.Context, _ store.SystemScope, claim domain.LogDrainClaim, _ time.Duration,
) (runs int64, held bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["drop"]; err != nil {
		return 0, false, err
	}
	c := m.held(claim)
	if c == nil {
		return 0, false, nil
	}
	m.drops = append(m.drops, claim.UpTo)
	*c = memoryCursor{last: claim.UpTo, failures: c.failures, servedAt: c.servedAt}
	return claim.UpTo - claim.After, true, nil
}

func (m *memoryStore) StopLogDrain(
	_ context.Context, _ store.SystemScope, claim domain.LogDrainClaim, stop domain.LogDrainStop,
) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["stop"]; err != nil {
		return false, err
	}
	c := m.held(claim)
	if c == nil {
		return false, nil
	}
	for i := range m.drains {
		if m.drains[i].ID == claim.Drain.ID {
			m.drains[i].Enabled = false
		}
	}
	m.stops = append(m.stops, stop)
	c.upTo, c.failures, c.owner = stop.UpTo, stop.Failures, ""
	return true, nil
}

func (m *memoryStore) SweepLogDrainFeed(context.Context, store.SystemScope, time.Duration, int) (domain.LogDrainSweep, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fail["sweep"]; err != nil {
		return domain.LogDrainSweep{}, err
	}
	return domain.LogDrainSweep{Expired: m.expired}, nil
}

// feedRun appends a finished run with the given number of events.
func (m *memoryStore) feedRun(projectID, runID string, events int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, known := m.events[runID]; !known {
		rows := make([]domain.RunEvent, 0, events)
		for i := range events {
			rows = append(rows, domain.RunEvent{ID: fmt.Sprintf("%s/%05d", runID, i), RunID: runID, Message: "line"})
		}
		m.events[runID] = rows
	}
	m.nextSeq++
	m.feed = append(m.feed, memoryFeedRow{seq: m.nextSeq, projectID: projectID, runID: runID})
}

func (m *memoryStore) feedRuns(projectID string, runs int) {
	for i := range runs {
		m.feedRun(projectID, fmt.Sprintf("%s-run-%04d", projectID, i), 1)
	}
}

func (m *memoryStore) cursor(drainID string) memoryCursor {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c := m.cursors[drainID]; c != nil {
		return *c
	}
	return memoryCursor{}
}

// makeDue ends every backoff.
func (m *memoryStore) makeDue() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.cursors {
		c.nextAt = time.Time{}
	}
}

// expireLeases ends every lease, as time passing does after a crash.
func (m *memoryStore) expireLeases() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.cursors {
		c.owner = ""
	}
}

func (m *memoryStore) held(claim domain.LogDrainClaim) *memoryCursor {
	if c := m.cursors[claim.Drain.ID]; c != nil && c.owner == claim.Token {
		return c
	}
	return nil
}

// drainDue sends everything that is due, as Run does, but on the caller's
// goroutine and until nothing is left to claim.
func drainDue(t *testing.T, w *Worker) {
	t.Helper()
	for range 10_000 {
		claims := w.claim(context.Background(), w.concurrency)
		if len(claims) == 0 {
			return
		}
		for i := range claims {
			claim := &claims[i]
			w.deliver(context.Background(), *claim)
		}
	}
	require.NoError(t, errors.New("the drains never ran out of due work"))
}
