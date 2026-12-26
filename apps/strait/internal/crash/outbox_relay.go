//go:build crash

package crash

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid"
)

// The level and timing of the database triggers that hold a relay point.
const (
	triggerRowLevel    = "ROW"
	triggerAfterUpdate = "AFTER UPDATE"
)

// feedBufferSize holds every update of a test, so a slow reader drops none.
const feedBufferSize = 20_000

// RelayFailoverBound is how long another relay may take to publish after the
// leader is gone: the failover bar of every background singleton.
const RelayFailoverBound = 45 * time.Second

// relaySessionName is the application_name of the outbox relay's own session,
// the one that holds its leader lock and listens for notifications.
const relaySessionName = "strait-outbox-relay"

// relayStaleFenceLog is part of what a relay logs when it finds that another one
// has taken over.
const relayStaleFenceLog = "relay fence is stale"

// RelayProcesses is one API process, which produces events and runs no relay,
// and two engine processes whose relays elect one leader.
func RelayProcesses(relayEnv map[string]string) []ProcessSpec {
	return []ProcessSpec{
		{Name: apiName, Mode: ModeAPI},
		{Name: "relay-a", Mode: ModeEngine, Env: relayEnv},
		{Name: "relay-b", Mode: ModeEngine, Env: relayEnv},
	}
}

// relayExec runs a statement on the stack database and retries it until it
// succeeds, since a database outage also cuts the harness's connections.
func (s *Stack) relayExec(ctx context.Context, query string, args ...any) error {
	_, err := relayRead(ctx, func(ctx context.Context) (struct{}, error) {
		_, err := s.DB.Exec(ctx, query, args...)
		return struct{}{}, err
	})
	if err != nil {
		return fmt.Errorf("run %q: %w", query, err)
	}
	return nil
}

// relayRead retries read until it succeeds.
func relayRead[T any](ctx context.Context, read func(context.Context) (T, error)) (T, error) {
	v, _, err := pollUntil(ctx, relayReadWait, read, func(T) bool { return true })
	return v, err
}

// relayWait polls read until done accepts it and returns how long that took.
// It fails when within passes first.
func relayWait[T any](ctx context.Context, within time.Duration, what string, read func(context.Context) (T, error), done func(T) bool) (T, time.Duration, error) {
	v, took, err := pollUntil(ctx, within, read, done)
	if err != nil {
		return v, took, fmt.Errorf("wait for %s: %w", what, err)
	}
	if !done(v) {
		return v, took, fmt.Errorf("%s did not happen within %s, last read %+v", what, within, v)
	}
	return v, took, nil
}

// RelayLeader is the database session that holds the relay's leader lock.
type RelayLeader struct {
	PID     int32
	LockKey int64
}

// RelayLeader reads the leading session. A zero PID means no relay leads.
func (s *Stack) RelayLeader(ctx context.Context) (RelayLeader, error) {
	var leader RelayLeader
	err := s.DB.QueryRow(ctx, `
		SELECT l.pid, (l.classid::bigint << 32) | l.objid::bigint
		FROM pg_locks l
		JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
		  AND a.datname = current_database() AND a.application_name = $1`,
		relaySessionName).Scan(&leader.PID, &leader.LockKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return RelayLeader{}, nil
	}
	if err != nil {
		return RelayLeader{}, fmt.Errorf("read the leading relay: %w", err)
	}
	return leader, nil
}

// RelayFence reads the relay's fencing token. A relay raises it when it takes
// over.
func (s *Stack) RelayFence(ctx context.Context) (int64, error) {
	return relayRead(ctx, func(ctx context.Context) (int64, error) {
		var fence int64
		err := s.DB.QueryRow(ctx, `SELECT fence FROM event_outbox_relay`).Scan(&fence)
		return fence, err
	})
}

// WaitRelayTakeover waits until a relay raised the fence above after and holds
// the leader lock, and returns how long that took.
func (s *Stack) WaitRelayTakeover(ctx context.Context, after int64) (time.Duration, error) {
	_, took, err := relayWait(ctx, RelayFailoverBound, "a relay takeover",
		func(ctx context.Context) (bool, error) {
			fence, err := s.RelayFence(ctx)
			if err != nil {
				return false, err
			}
			leader, err := s.RelayLeader(ctx)
			return fence > after && leader.PID != 0, err
		},
		func(took bool) bool { return took })
	return took, err
}

// ElectRelay makes leader the leading relay: it stops every process named,
// starts leader alone until it leads, then starts the followers.
func (s *Stack) ElectRelay(ctx context.Context, leader *Process, followers ...*Process) error {
	for _, p := range append([]*Process{leader}, followers...) {
		if err := p.Kill(); err != nil {
			return err
		}
	}
	if _, _, err := relayWait(ctx, RelayFailoverBound, "the leader lock to free", s.RelayLeader,
		func(l RelayLeader) bool { return l.PID == 0 }); err != nil {
		return err
	}
	fence, err := s.RelayFence(ctx)
	if err != nil {
		return err
	}
	if err := leader.Start(ctx); err != nil {
		return err
	}
	if _, err := s.WaitRelayTakeover(ctx, fence); err != nil {
		return err
	}
	for _, p := range followers {
		if err := p.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}

// KillRelayLeader kills leader, waits for another relay to take over, and
// returns how long that took. The killed process stays down.
func (s *Stack) KillRelayLeader(ctx context.Context, leader *Process) (time.Duration, error) {
	fence, err := s.RelayFence(ctx)
	if err != nil {
		return 0, err
	}
	killed := time.Now()
	if err := leader.Kill(); err != nil {
		return 0, err
	}
	if _, err := s.WaitRelayTakeover(ctx, fence); err != nil {
		return 0, err
	}
	return time.Since(killed), nil
}

// TerminateBackend ends a server session of the stack database, as a database
// or network failure would, and waits until it is gone.
func (s *Stack) TerminateBackend(ctx context.Context, pid int32) error {
	if err := s.relayExec(ctx, `SELECT pg_terminate_backend($1)`, pid); err != nil {
		return err
	}
	return s.WaitBackendGone(ctx, pid)
}

// WaitBackendGone waits until a server session ended, with its transaction and
// locks.
func (s *Stack) WaitBackendGone(ctx context.Context, pid int32) error {
	_, _, err := relayWait(ctx, relayStateWait, fmt.Sprintf("backend %d to end", pid),
		func(ctx context.Context) (int, error) {
			var n int
			err := s.DB.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE pid = $1`, pid).Scan(&n)
			return n, err
		},
		func(n int) bool { return n == 0 })
	return err
}

// RelayPoint is a point of a relay pass a RelayGate can hold at.
type RelayPoint struct {
	table, timing, level, when string
	// atCommit holds the transaction at its commit instead of at the statement,
	// so a write inside a longer transaction commits although the process that
	// made it is already gone.
	atCommit bool
}

// RelayAfterDeliveryRows holds a pass once it wrote the delivery rows of the
// batch that holds runID, before anything else: the audit entries of the batch
// are not appended, no live update is published and nothing is committed.
func RelayAfterDeliveryRows(runID string) RelayPoint {
	return RelayPoint{
		table: "notification_deliveries", timing: "AFTER INSERT", level: triggerRowLevel,
		when: fmt.Sprintf("WHEN (NEW.payload->>'run_id' = '%s')", uuid.MustParse(runID)),
	}
}

// RelayBeforeMark holds a pass after it published its live updates and before it
// marks the events published.
func RelayBeforeMark() RelayPoint {
	return RelayPoint{table: "event_outbox", timing: "BEFORE UPDATE", level: "STATEMENT"}
}

// RelayGate holds a relay inside one of its own statements, so a test can kill,
// pause, or cut off its process at an exact point of a pass. It is a trigger in
// the stack database: the product code has no hook for it.
type RelayGate struct {
	s     *Stack
	name  string
	table string
	key   int64
}

// relayGateKeys numbers the gates. The numbers are advisory lock keys, kept
// away from the ones the engine takes.
var relayGateKeys atomic.Int64

const relayGateKeyBase = 1_900_000_000

const relayGateFunction = `
	CREATE OR REPLACE FUNCTION crash_relay_gate() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF EXISTS (SELECT 1 FROM crash_relay_gates g WHERE g.name = TG_ARGV[0] AND g.held) THEN
			PERFORM pg_advisory_xact_lock_shared(TG_ARGV[1]::bigint);
			WHILE EXISTS (SELECT 1 FROM crash_relay_gates g WHERE g.name = TG_ARGV[0] AND g.held) LOOP
				PERFORM pg_sleep(0.02);
			END LOOP;
		END IF;
		IF TG_LEVEL = 'ROW' THEN
			RETURN NEW;
		END IF;
		RETURN NULL;
	END $$`

// trigger is the statement that puts the gate at the point.
func (p RelayPoint) trigger(g *RelayGate) string {
	kind, deferral := "TRIGGER", ""
	if p.atCommit {
		kind, deferral = "CONSTRAINT TRIGGER", "DEFERRABLE INITIALLY DEFERRED "
	}
	return fmt.Sprintf(`CREATE %s %s %s ON %s %sFOR EACH %s %s EXECUTE FUNCTION crash_relay_gate('%s', '%d')`,
		kind, g.name, p.timing, p.table, deferral, p.level, p.when, g.name, g.key)
}

// HoldRelayAt installs a closed gate at point.
func (s *Stack) HoldRelayAt(ctx context.Context, point RelayPoint) (*RelayGate, error) {
	key := relayGateKeyBase + relayGateKeys.Add(1)
	g := &RelayGate{s: s, name: fmt.Sprintf("crash_relay_gate_%d", key), table: point.table, key: key}
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS crash_relay_gates (name text PRIMARY KEY, held boolean NOT NULL)`,
		relayGateFunction,
		fmt.Sprintf(`INSERT INTO crash_relay_gates (name, held) VALUES ('%s', true)`, g.name),
		point.trigger(g),
	} {
		if err := s.relayExec(ctx, statement); err != nil {
			return nil, fmt.Errorf("install relay gate: %w", err)
		}
	}
	return g, nil
}

// WaitHeld waits until a relay is held at the gate and returns its backend.
func (g *RelayGate) WaitHeld(ctx context.Context) (int32, error) {
	pid, _, err := relayWait(ctx, relayStateWait, "a relay at the gate",
		func(ctx context.Context) (int32, error) {
			var pid int32
			err := g.s.DB.QueryRow(ctx, `
				SELECT COALESCE((
					SELECT l.pid FROM pg_locks l
					JOIN pg_database d ON d.oid = l.database
					WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
					  AND l.objid::bigint = $1 AND d.datname = current_database()
					LIMIT 1), 0)`, g.key).Scan(&pid)
			return pid, err
		},
		func(pid int32) bool { return pid != 0 })
	return pid, err
}

// Release lets the held relay, and every later one, through.
func (g *RelayGate) Release(ctx context.Context) error {
	return g.s.relayExec(ctx, `UPDATE crash_relay_gates SET held = false WHERE name = $1`, g.name)
}

// Remove releases the gate and drops its trigger.
func (g *RelayGate) Remove(ctx context.Context) error {
	if err := g.Release(ctx); err != nil {
		return err
	}
	return g.s.relayExec(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON %s`, g.name, g.table))
}

// FailRelayDelivery makes every notification delivery of runID fail, so the
// relay owes its events to that sink. The returned function repairs it.
func (s *Stack) FailRelayDelivery(ctx context.Context, runID string) (func(context.Context) error, error) {
	name := "crash_relay_refuse_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	for _, statement := range []string{
		`CREATE OR REPLACE FUNCTION crash_relay_refuse() RETURNS trigger LANGUAGE plpgsql
		 AS $$ BEGIN RAISE EXCEPTION 'refused by the crash harness'; END $$`,
		fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON notification_deliveries FOR EACH ROW
			WHEN (NEW.payload->>'run_id' = '%s') EXECUTE FUNCTION crash_relay_refuse()`, name, uuid.MustParse(runID)),
	} {
		if err := s.relayExec(ctx, statement); err != nil {
			return nil, fmt.Errorf("break relay delivery: %w", err)
		}
	}
	return func(ctx context.Context) error {
		return s.relayExec(ctx, `DROP TRIGGER IF EXISTS `+name+` ON notification_deliveries`)
	}, nil
}

// RelayStandIn is the harness acting as a successor relay: it holds the leader
// lock and the fence row on sessions of its own.
type RelayStandIn struct {
	fence *pgx.Conn
	lock  *pgx.Conn
	once  sync.Once
}

// LockRelayFence locks the fence row, so the leader's next pass stops before it
// reads the fence.
func (s *Stack) LockRelayFence(ctx context.Context) (*RelayStandIn, error) {
	r := &RelayStandIn{}
	var err error
	if r.fence, err = pgx.Connect(ctx, s.DatabaseURL()); err != nil {
		return nil, fmt.Errorf("connect the stand-in relay: %w", err)
	}
	s.addCloser(r.Close)
	if r.lock, err = pgx.Connect(ctx, s.DatabaseURL()); err != nil {
		return nil, fmt.Errorf("connect the stand-in relay: %w", err)
	}
	for _, statement := range []string{`BEGIN`, `SELECT fence FROM event_outbox_relay WHERE id FOR UPDATE`} {
		if _, err := r.fence.Exec(ctx, statement); err != nil {
			return nil, fmt.Errorf("lock the relay fence: %w", err)
		}
	}
	return r, nil
}

// WaitRelayAtFence waits until a relay pass is waiting for the fence row.
func (s *Stack) WaitRelayAtFence(ctx context.Context) error {
	_, _, err := relayWait(ctx, relayReadWait, "a relay pass at the fence",
		func(ctx context.Context) (int, error) {
			var n int
			err := s.DB.QueryRow(ctx, `
				SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock'
				  AND query LIKE '%FROM event_outbox_relay%FOR SHARE%'`).Scan(&n)
			return n, err
		},
		func(n int) bool { return n > 0 })
	return err
}

// TakeOver does what a successor does: it takes the leader lock once the old
// leader's session ends, raises the fence, and commits.
func (r *RelayStandIn) TakeOver(ctx context.Context, s *Stack, old RelayLeader) error {
	if err := s.TerminateBackend(ctx, old.PID); err != nil {
		return err
	}
	if _, err := r.lock.Exec(ctx, `SELECT pg_advisory_lock($1)`, old.LockKey); err != nil {
		return fmt.Errorf("take the leader lock: %w", err)
	}
	for _, statement := range []string{`UPDATE event_outbox_relay SET fence = fence + 1 WHERE id`, `COMMIT`} {
		if _, err := r.fence.Exec(ctx, statement); err != nil {
			return fmt.Errorf("raise the relay fence: %w", err)
		}
	}
	return nil
}

// Close ends the stand-in's sessions, which frees the leader lock. It is safe to
// call more than once.
//
//nolint:contextcheck,nolintlint // closing must work after the caller's context is done
func (r *RelayStandIn) Close() {
	r.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, conn := range []*pgx.Conn{r.fence, r.lock} {
			if conn != nil {
				_ = conn.Close(ctx)
			}
		}
	})
}

// LogsStaleFenceBesides reports whether p logged, in a line that is not
// one of known, that a pass of its relay found another relay had taken over. The
// log tail spans restarts, so a caller passes the lines it already had.
func LogsStaleFenceBesides(p *Process, known []string) bool {
	return slices.ContainsFunc(p.LogTail(), func(line string) bool {
		return strings.Contains(line, relayStaleFenceLog) && !slices.Contains(known, line)
	})
}

// RelayFeed records the live updates published for one project's runs, as a
// dashboard receives them.
type RelayFeed struct {
	mu      sync.Mutex
	updates []RelayUpdate
}

// RelayUpdate is one live update.
type RelayUpdate struct {
	EventID string
	At      time.Time
}

// WatchRuns subscribes to the live run updates of a project. It reaches Redis
// directly, so a ProxyRedis outage does not cut it.
func (s *Stack) WatchRuns(ctx context.Context, projectID string) (*RelayFeed, error) {
	return s.watchLive(ctx, domain.RealtimeChannel(projectID, domain.RealtimeRuns))
}

func (s *Stack) watchLive(ctx context.Context, channel string) (*RelayFeed, error) {
	client := redis.NewClient(&redis.Options{Addr: s.Dependencies().Redis.Addr, DB: s.Dependencies().Redis.DB})
	sub := client.Subscribe(ctx, channel)
	if _, err := sub.Receive(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("watch live updates: %w", err), sub.Close(), client.Close())
	}
	f := &RelayFeed{}
	messages := sub.Channel(redis.WithChannelSize(feedBufferSize))
	var readers goroutines
	readers.Go("live updates", func() {
		for message := range messages {
			var update struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal([]byte(message.Payload), &update); err != nil {
				s.TB().Errorf("crash harness: a live update on %s is not readable: %v", channel, err)
				continue
			}
			f.mu.Lock()
			f.updates = append(f.updates, RelayUpdate{EventID: publicid.UUID(update.ID), At: time.Now()})
			f.mu.Unlock()
		}
	})
	s.addCloser(func() {
		_ = sub.Close()
		readers.Wait()
		_ = client.Close()
	})
	return f, nil
}

// Updates returns every update received, repeats included, in arrival order.
func (f *RelayFeed) Updates() []RelayUpdate {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.updates)
}

// Seen returns the event ids in arrival order with repeats dropped, which is
// what a client that dedupes by event id applies.
func (f *RelayFeed) Seen() []string {
	updates := f.Updates()
	seen := make(map[string]bool, len(updates))
	ids := make([]string, 0, len(updates))
	for _, u := range updates {
		if !seen[u.EventID] {
			seen[u.EventID] = true
			ids = append(ids, u.EventID)
		}
	}
	return ids
}

// SeenOf is Seen limited to the given events, for the order of one aggregate.
func (f *RelayFeed) SeenOf(ids []string) []string {
	return slices.DeleteFunc(f.Seen(), func(id string) bool { return !slices.Contains(ids, id) })
}

// Counts returns how often each event arrived.
func (f *RelayFeed) Counts() map[string]int {
	counts := map[string]int{}
	for _, u := range f.Updates() {
		counts[u.EventID]++
	}
	return counts
}

// FirstArrivals returns when each event first arrived.
func (f *RelayFeed) FirstArrivals() map[string]time.Time {
	first := map[string]time.Time{}
	for _, u := range f.Updates() {
		if _, ok := first[u.EventID]; !ok {
			first[u.EventID] = u.At
		}
	}
	return first
}

// Wait waits until every one of ids arrived.
func (f *RelayFeed) Wait(ctx context.Context, within time.Duration, ids []string) error {
	_, _, err := relayWait(ctx, within, fmt.Sprintf("%d live updates", len(ids)),
		func(context.Context) (int, error) {
			first := f.FirstArrivals()
			missing := 0
			for _, id := range ids {
				if _, ok := first[id]; !ok {
					missing++
				}
			}
			return missing, nil
		},
		func(missing int) bool { return missing == 0 })
	return err
}

// RelayProject is a project with one webhook subscription and one notification
// channel, so each event of a completed run leaves an audit entry, a webhook
// delivery, and a notification delivery.
type RelayProject struct {
	s              *Stack
	ID             string
	SubscriptionID string
	ChannelID      string
	Feed           *RelayFeed
}

// NewRelayProject prepares a project of its own.
func (s *Stack) NewRelayProject(ctx context.Context) (*RelayProject, error) {
	return s.RelayProjectFor(ctx, uuid.NewString())
}

// RelayProjectFor adds the delivery targets and the live feed to a project.
func (s *Stack) RelayProjectFor(ctx context.Context, projectID string) (*RelayProject, error) {
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	s.addCloser(receiver.Close)

	p := &RelayProject{s: s, ID: projectID}
	if err := s.DB.QueryRow(ctx, `
		INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
		VALUES ($1, $2, ARRAY['run.completed'], 'whsec_crash') RETURNING id::text`,
		p.ID, receiver.URL).Scan(&p.SubscriptionID); err != nil {
		return nil, fmt.Errorf("add a webhook subscription: %w", err)
	}
	if err := s.DB.QueryRow(ctx, `
		INSERT INTO notification_channels (project_id, channel_type, name, config)
		VALUES ($1, 'webhook', 'crash', $2) RETURNING id::text`,
		p.ID, []byte(`{"url":"`+receiver.URL+`"}`)).Scan(&p.ChannelID); err != nil {
		return nil, fmt.Errorf("add a notification channel: %w", err)
	}
	feed, err := s.WatchRuns(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	p.Feed = feed
	return p, nil
}

// Completed returns an event saying that runID completed. Events of one run
// share an aggregate.
func (p *RelayProject) Completed(runID string) events.Event {
	return events.Event{
		ID:            domain.NewIDString(),
		ProjectID:     p.ID,
		Topic:         "run.state_changed",
		AggregateType: "run",
		AggregateID:   runID,
		Payload: map[string]any{
			"run_id": runID, bodyJobID: uuid.NewString(), "state": string(domain.RunStateCompleted), "attempt": 1,
		},
	}
}

// Publish commits one event per run id, in order, in one transaction, and
// returns the event ids.
func (p *RelayProject) Publish(ctx context.Context, runIDs ...string) ([]string, error) {
	batch := make([]events.Event, len(runIDs))
	ids := make([]string, len(runIDs))
	for i, runID := range runIDs {
		batch[i] = p.Completed(runID)
		ids[i] = batch[i].ID
	}
	err := pgx.BeginFunc(ctx, p.s.DB, func(tx pgx.Tx) error {
		return events.Publish(ctx, tx, batch...)
	})
	if err != nil {
		return nil, fmt.Errorf("publish %d events: %w", len(batch), err)
	}
	return ids, nil
}

// RelaySinks is what the relay has committed for a project.
type RelaySinks struct {
	// Pending counts events not marked published. The audit entries a pass writes
	// announce themselves with events of their own, which are left out.
	Pending int
	// Audits holds the audit entry ids, which are event ids.
	Audits []string
	// Webhooks and Notifications hold the dedupe keys of the delivery rows.
	Webhooks      []string
	Notifications []string
}

// Sinks reads what the relay committed.
func (p *RelayProject) Sinks(ctx context.Context) (RelaySinks, error) {
	return relayRead(ctx, func(ctx context.Context) (RelaySinks, error) {
		var out RelaySinks
		err := p.s.DB.QueryRow(ctx, `
			SELECT
				(SELECT count(*) FROM event_outbox
				 WHERE project_id = $1 AND published_at IS NULL AND topic <> 'record.appended'),
				ARRAY(SELECT id::text FROM record_entries WHERE project_id = $1),
				ARRAY(SELECT COALESCE(dedupe_key, '') FROM webhook_deliveries WHERE project_id = $1),
				ARRAY(SELECT COALESCE(dedupe_key, '') FROM notification_deliveries WHERE project_id = $1)`,
			p.ID).Scan(&out.Pending, &out.Audits, &out.Webhooks, &out.Notifications)
		return out, err
	})
}

// WebhookKeys and NotificationKeys are the dedupe keys the events' delivery rows
// carry when each was delivered once.
func (p *RelayProject) WebhookKeys(ids []string) []string { return relayKeys(ids, p.SubscriptionID) }

// NotificationKeys is WebhookKeys for notification deliveries.
func (p *RelayProject) NotificationKeys(ids []string) []string { return relayKeys(ids, p.ChannelID) }

func relayKeys(eventIDs []string, targetID string) []string {
	keys := make([]string, len(eventIDs))
	for i, id := range eventIDs {
		keys[i] = "event:" + id + ":" + targetID
	}
	return keys
}

// WaitPublished waits until no event of the project is left to publish.
func (p *RelayProject) WaitPublished(ctx context.Context, within time.Duration) (time.Duration, error) {
	_, took, err := relayWait(ctx, within, "every event of the project to be published",
		func(ctx context.Context) (int, error) {
			var pending int
			err := p.s.DB.QueryRow(ctx, `
				SELECT count(*) FROM event_outbox
				WHERE project_id = $1 AND published_at IS NULL AND topic <> 'record.appended'`, p.ID).Scan(&pending)
			return pending, err
		},
		func(pending int) bool { return pending == 0 })
	return took, err
}

// RelayRow is the delivery state of one outbox row.
type RelayRow struct {
	Attempts      int
	NextAttemptAt *time.Time
	PublishedAt   *time.Time
}

// RelayRow reads the delivery state of an event.
func (s *Stack) RelayRow(ctx context.Context, eventID string) (RelayRow, error) {
	return relayRead(ctx, func(ctx context.Context) (RelayRow, error) {
		var row RelayRow
		err := s.DB.QueryRow(ctx, `SELECT attempts, next_attempt_at, published_at FROM event_outbox WHERE id = $1`, eventID).
			Scan(&row.Attempts, &row.NextAttemptAt, &row.PublishedAt)
		return row, err
	})
}

// RelayOwed is what the relay noted about an event the notifications did not get.
type RelayOwed struct {
	Attempts      int
	NextAttemptAt time.Time
}

// RelayOwed reads the note of an event, and ok is false when there is none.
func (s *Stack) RelayOwed(ctx context.Context, eventID string) (owed RelayOwed, ok bool, err error) {
	owed, err = relayRead(ctx, func(ctx context.Context) (RelayOwed, error) {
		var o RelayOwed
		err := s.DB.QueryRow(ctx, `
			SELECT attempts, next_attempt_at FROM event_sink_owed
			WHERE event_id = $1 AND sink = 'notification deliveries'`, eventID).Scan(&o.Attempts, &o.NextAttemptAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return RelayOwed{Attempts: -1}, nil
		}
		return o, err
	})
	return owed, owed.Attempts >= 0, err
}

// RelayStream publishes one event at a time at a steady rate until Stop.
type RelayStream struct {
	cancel context.CancelFunc
	wg     goroutines

	mu        sync.Mutex
	committed map[string]time.Time
	err       error
}

// StartStream commits an event of a new run every interval. The stack stops a
// stream left running.
func (p *RelayProject) StartStream(ctx context.Context, interval time.Duration) *RelayStream {
	ctx, cancel := context.WithCancel(ctx)
	st := &RelayStream{cancel: cancel, committed: map[string]time.Time{}}
	st.wg.Go("event stream", func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			// A publish cut by Stop would leave its commit unknown, so it runs
			// to its end.
			ids, err := p.Publish(context.WithoutCancel(ctx), uuid.NewString())
			st.mu.Lock()
			if err != nil {
				st.err = errors.Join(st.err, err)
			} else {
				st.committed[ids[0]] = time.Now()
			}
			st.mu.Unlock()
		}
	})
	p.s.addCloser(func() { _, _ = st.Stop() })
	return st
}

// Stop ends the stream and returns when each event's commit returned.
func (st *RelayStream) Stop() (map[string]time.Time, error) {
	st.cancel()
	st.wg.Wait()
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.committed, st.err
}

// RedisProxy is the PostgresProxy's TCP cut in front of Redis: Failover drops
// every connection and refuses new ones for the outage.
type RedisProxy = PostgresProxy

// ProxyRedis routes every process of the stack to Redis through a proxy and
// restarts each so it reconnects through it.
func (s *Stack) ProxyRedis(ctx context.Context) (*RedisProxy, error) {
	proxy, err := newPostgresProxy(ctx, s.Dependencies().Redis.Addr)
	if err != nil {
		return nil, err
	}
	s.addCloser(proxy.Close)

	proxied := url.URL{Scheme: "redis", Host: proxy.Addr(), Path: fmt.Sprintf("/%d", s.Dependencies().Redis.DB)}
	for _, p := range s.Processes() {
		p.SetEnv("REDIS_URL", proxied.String())
		if err := p.Restart(ctx); err != nil {
			return nil, fmt.Errorf("restart %s through the redis proxy: %w", p.Name(), err)
		}
	}
	return proxy, nil
}
