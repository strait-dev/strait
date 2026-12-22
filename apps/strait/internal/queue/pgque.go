package queue

// Strait's pgque queue engine uses a vendored and modified SQL snapshot of
// PgQue, PgQ Universal Edition: https://github.com/NikolayS/pgque.
// PgQue is Apache-2.0 licensed and includes code derived from PgQ, originally
// developed at Skype Technologies OU by Marko Kreen under the ISC License.
// Permission to use, copy, modify, and distribute the PgQ-derived portions is
// granted with copyright and permission notices retained; those portions are
// provided "AS IS" without warranty.
// Strait uses PgQue as its PostgreSQL ready-event log; Strait owns run state,
// execution ownership, retries, pipelines, workers, observability, and APIs.

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	pgQueConsumerName          = "strait"
	pgQueReceiveAll            = 2147483647
	pgQueMaxAttempts           = 3
	pgQueMaxDequeueFillBatches = 32
	pgQueMaxCatchUpBatches     = 64
)

const pgQueDefaultTickInterval = 50 * time.Millisecond

const pgQueDefaultMaintenanceInterval = 30 * time.Second

const pgQueDefaultRotationPeriod = 5 * time.Minute

type PgQueConfig struct {
	TickInterval time.Duration
	// TickIdleInterval is the longest the background ticker waits between calls while they make
	// no tick. It never goes below TickInterval.
	TickIdleInterval time.Duration
	// ForcedTickGap is the least time between two ticks that claims force on a route. A claim
	// that finds the gap not yet passed waits out the rest of it, so the events it was woken for
	// are visible when it receives.
	ForcedTickGap       time.Duration
	MaintenanceInterval time.Duration
	RotationPeriod      time.Duration
	ConsumerName        string
	NackDelay           time.Duration
	// Partitions are the projects this process claims for one at a time, when it claims for
	// some projects only. A claim for one of them leaves the events of the others in the
	// batch for their own claims.
	Partitions    []string
	ReceiveWindow int
	// Lease is how long a claim holds a run without a heartbeat before the
	// run counts as lost.
	Lease  time.Duration
	Logger *slog.Logger
	// RunAdmission, when set, counts and limits new runs inside the enqueue
	// transaction; see RunAdmission.
	RunAdmission RunAdmission
	// OnNewRoute, when set, is called when this queue sets up a route. A queue
	// of the same process that claims on another pool passes its
	// ForgetWorkerRoutes, so the first run of a route does not wait for that
	// queue's list of routes to expire.
	OnNewRoute func(routeKey string)
	// RunCounter, when set, counts a single new run in the statement that
	// inserts it. It must count what RunAdmission counts; see RunCounter.
	RunCounter RunCounter
}

func (c PgQueConfig) normalized() PgQueConfig {
	if c.TickInterval <= 0 {
		c.TickInterval = pgQueDefaultTickInterval
	}
	if c.TickIdleInterval <= 0 {
		c.TickIdleInterval = time.Second
	}
	c.TickIdleInterval = max(c.TickIdleInterval, c.TickInterval)
	if c.ForcedTickGap <= 0 {
		c.ForcedTickGap = 10 * time.Millisecond
	}
	if c.MaintenanceInterval <= 0 {
		c.MaintenanceInterval = pgQueDefaultMaintenanceInterval
	}
	if c.RotationPeriod <= 0 {
		c.RotationPeriod = pgQueDefaultRotationPeriod
	}
	if c.ConsumerName == "" {
		c.ConsumerName = pgQueConsumerName
	}
	if c.NackDelay <= 0 {
		c.NackDelay = time.Second
	}
	if c.ReceiveWindow <= 0 {
		c.ReceiveWindow = 100
	}
	if c.Lease <= 0 {
		c.Lease = time.Minute
	}
	return c
}

type PgQueQueue struct {
	db            store.DBTX
	runWriter     *PostgresRunWriter
	cfg           PgQueConfig
	logger        *slog.Logger
	routeMu       sync.Mutex
	routeStates   map[string]*pgQueRouteState
	routeCache    map[string]pgQueRouteCacheEntry
	routeRefCache map[domain.WorkerQueueRef]pgQueRouteCacheEntry

	workerRouteCursor atomic.Uint64
	// unseen is what TakeUnseen reports.
	unseen atomic.Bool
}

type pgQueRouteState struct {
	// mu guards activeBatch and what it points to, and the look ahead.
	mu sync.Mutex
	// setup holds one value while a caller sets the route up. It is a channel
	// so that a wait for it can be given up.
	setup       chan struct{}
	queueName   string
	configured  atomic.Bool
	activeBatch *pgQueActiveBatch
	// manyProjects says the runs of the route are of any project.
	manyProjects bool
	// looking says a claim is looking ahead, nextLook is when the next one may, and lookGap is
	// the pause after the last one.
	looking  bool
	nextLook time.Time
	lookGap  time.Duration

	// receiving holds one value while a caller receives the next batch, through its wait
	// for a tick. It guards the fields below and is taken before mu. It is a channel so
	// that a wait for it can be given up.
	receiving chan struct{}
	// tickBegan and lastForceTick are the start and the end of the last forced tick.
	tickBegan     time.Time
	lastForceTick time.Time
	// lastLagProbe is when the consumer lag was last read for the metric after a batch with events.
	lastLagProbe time.Time
	// unreadTicks says ticks may be waiting behind the last batch received.
	unreadTicks bool
}

func newPgQueRouteState(queueName string) *pgQueRouteState {
	return &pgQueRouteState{queueName: queueName, setup: make(chan struct{}, 1), receiving: make(chan struct{}, 1)}
}

type pgQueRouteCacheEntry struct {
	routes    []string
	expiresAt time.Time
}

type pgQueReadyEvent struct {
	RunID      string `json:"run_id"`
	RouteKey   string `json:"route_key"`
	Generation int64  `json:"generation"`
	Priority   int    `json:"priority"`
}

type pgQueMessage struct {
	ID      int64
	BatchID int64
	Payload string
}

func NewPgQueQueue(db store.DBTX, runWriter *PostgresRunWriter, cfg PgQueConfig) *PgQueQueue {
	if runWriter == nil {
		runWriter = NewPostgresRunWriter(db)
	}
	cfg = cfg.normalized()
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &PgQueQueue{
		db:            db,
		runWriter:     runWriter,
		cfg:           cfg,
		logger:        logger,
		routeStates:   make(map[string]*pgQueRouteState),
		routeCache:    make(map[string]pgQueRouteCacheEntry),
		routeRefCache: make(map[domain.WorkerQueueRef]pgQueRouteCacheEntry),
	}
}

var (
	_ Queue = (*PgQueQueue)(nil)
	_ interface {
		EnqueueExisting(ctx context.Context, run *domain.JobRun) error
	} = (*PgQueQueue)(nil)
)

var _ interface {
	RunTicker(ctx context.Context)
	Maintain(ctx context.Context) error
} = (*PgQueQueue)(nil)
