package diag

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// activityQuery reads every client session of the database under load.
const activityQuery = Marker + `
SELECT a.pid, COALESCE(a.state, ''), COALESCE(a.wait_event_type, ''), COALESCE(a.wait_event, ''),
       left(COALESCE(a.query, ''), 400), COALESCE(pg_blocking_pids(a.pid), '{}')::int4[],
       COALESCE((SELECT string_agg(DISTINCT l.relation::regclass::text, ',')
                 FROM pg_locks l WHERE l.pid = a.pid AND l.locktype = 'tuple'), '')
FROM pg_stat_activity a
WHERE a.datname = $1 AND a.backend_type = 'client backend' AND a.pid <> pg_backend_pid()`

// WaitRow is one ranked line of the wait table.
type WaitRow struct {
	// Key is what the sessions were doing: "Lock:transactionid", "IO:DataFileRead",
	// "CPU (active, no wait)", "idle in transaction", and so on.
	Key string `json:"key"`
	// Samples is how many session readings fell in it.
	Samples int `json:"samples"`
	// Share is Samples over all non-idle readings.
	Share float64 `json:"share"`
	// Statements are the statements the sessions in this state were running, by
	// readings.
	Statements []CountedText `json:"statements,omitempty"`
}

// CountedText is a text with how many times it was seen.
type CountedText struct {
	Text  string `json:"text"`
	Count int    `json:"count"`
}

// WaitSummary is what the sampler saw.
type WaitSummary struct {
	// Ticks is how many times the sessions were read; Readings how many session
	// rows those reads returned in total.
	Ticks    int `json:"ticks"`
	Readings int `json:"readings"`
	// AvgSessions is the mean number of client sessions per read.
	AvgSessions float64 `json:"avg_sessions"`
	// States counts readings by session state ("active", "idle in transaction",
	// "idle").
	States map[string]int `json:"states"`
	// Waits ranks the non-idle readings by wait event.
	Waits []WaitRow `json:"waits"`
	// LockWaits ranks "waiting statement, blocked behind the last statement of
	// the session that holds the lock".
	LockWaits []CountedText `json:"lock_waits,omitempty"`
	// IdleInTransaction ranks the last statement of sessions that sat idle in a
	// transaction: a transaction that holds a connection while it waits on
	// something outside the database.
	IdleInTransaction []CountedText `json:"idle_in_transaction,omitempty"`
}

type sampler struct {
	cancel context.CancelFunc
	done   chan struct{}
	conn   *pgx.Conn

	mu       sync.Mutex
	ticks    int
	readings int
	states   map[string]int
	waits    map[string]int
	waitStmt map[string]map[string]int
	lock     map[string]int
	idleTx   map[string]int
	notes    []string
	topN     int
	markers  []string
}

func startSampler(ctx context.Context, conn *pgx.Conn, cfg Config, database string) *sampler {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s := &sampler{
		cancel: cancel, done: make(chan struct{}), conn: conn,
		states: map[string]int{}, waits: map[string]int{}, waitStmt: map[string]map[string]int{},
		lock: map[string]int{}, idleTx: map[string]int{}, topN: cfg.TopN, markers: cfg.IgnoreMarkers,
	}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(cfg.SampleEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.read(ctx, database); err != nil {
					if ctx.Err() != nil {
						return
					}
					s.mu.Lock()
					if len(s.notes) < 5 {
						s.notes = append(s.notes, "wait sampler: "+err.Error())
					}
					s.mu.Unlock()
				}
			}
		}
	}()
	return s
}

type activityRow struct {
	pid      int32
	state    string
	waitType string
	waitName string
	query    string
	blockers []int32
	// tupleRelation is the table of a row the session holds or waits for the
	// lock of, which names the hot row a lock wait queues on.
	tupleRelation string
}

func (s *sampler) read(ctx context.Context, database string) error {
	rows, err := s.conn.Query(ctx, activityQuery, database)
	if err != nil {
		return fmt.Errorf("read pg_stat_activity: %w", err)
	}
	var all []activityRow
	for rows.Next() {
		var r activityRow
		if err := rows.Scan(&r.pid, &r.state, &r.waitType, &r.waitName, &r.query, &r.blockers, &r.tupleRelation); err != nil {
			rows.Close()
			return fmt.Errorf("scan pg_stat_activity: %w", err)
		}
		all = append(all, r)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read pg_stat_activity: %w", err)
	}
	byPID := make(map[int32]activityRow, len(all))
	for _, r := range all {
		byPID[r.pid] = r
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.ticks++
	for _, r := range all {
		if ignored(r.query, s.markers) {
			continue
		}
		s.readings++
		s.states[r.state]++
		switch r.state {
		case "idle":
			continue
		case "idle in transaction", "idle in transaction (aborted)":
			s.idleTx[Normalize(r.query)]++
			s.add(r.state, r.query)
			continue
		}
		key := "CPU (active, no wait)"
		if r.waitType != "" {
			key = r.waitType + ":" + r.waitName
		}
		s.add(key, r.query)
		if r.waitType == "Lock" && len(r.blockers) > 0 {
			holder := "unknown session"
			if b, ok := byPID[r.blockers[0]]; ok {
				holder = b.state + ": " + Normalize(b.query)
			}
			waitKey := Normalize(r.query) + "  <-blocked by->  " + holder
			if r.tupleRelation != "" {
				waitKey += "  [row of " + r.tupleRelation + "]"
			}
			s.lock[waitKey]++
		}
	}
	return nil
}

func (s *sampler) add(key, query string) {
	s.waits[key]++
	m := s.waitStmt[key]
	if m == nil {
		m = map[string]int{}
		s.waitStmt[key] = m
	}
	// The statement map of one key is bounded: past 200 distinct texts a new one
	// is folded into "other".
	text := Normalize(query)
	if _, ok := m[text]; !ok && len(m) >= 200 {
		text = "(other)"
	}
	m[text]++
}

type samplerResult struct {
	s     *sampler
	notes []string
}

func (s *sampler) stop() samplerResult {
	s.cancel()
	<-s.done
	_ = s.conn.Close(context.Background())
	s.mu.Lock()
	defer s.mu.Unlock()
	return samplerResult{s: s, notes: slices.Clone(s.notes)}
}

func (r samplerResult) summary(topN int) WaitSummary {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	out := WaitSummary{Ticks: s.ticks, Readings: s.readings, States: map[string]int{}}
	for k, v := range s.states {
		out.States[k] = v
	}
	if s.ticks > 0 {
		out.AvgSessions = float64(s.readings) / float64(s.ticks)
	}
	busy := 0
	for _, n := range s.waits {
		busy += n
	}
	for key, n := range s.waits {
		row := WaitRow{Key: key, Samples: n}
		if busy > 0 {
			row.Share = float64(n) / float64(busy)
		}
		row.Statements = rank(s.waitStmt[key], 3)
		out.Waits = append(out.Waits, row)
	}
	sort.Slice(out.Waits, func(i, j int) bool {
		if out.Waits[i].Samples != out.Waits[j].Samples {
			return out.Waits[i].Samples > out.Waits[j].Samples
		}
		return out.Waits[i].Key < out.Waits[j].Key
	})
	if len(out.Waits) > topN {
		out.Waits = out.Waits[:topN]
	}
	out.LockWaits = rank(s.lock, topN)
	out.IdleInTransaction = rank(s.idleTx, topN)
	return out
}

// rank returns the n most counted texts, ties by text.
func rank(counts map[string]int, n int) []CountedText {
	out := make([]CountedText, 0, len(counts))
	for text, c := range counts {
		out = append(out, CountedText{Text: text, Count: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Text < out[j].Text
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// Normalize makes a statement text comparable: comments are dropped, runs of
// white space collapse to one space and the text is cut at 160 characters.
func Normalize(query string) string {
	q := query
	for {
		trimmed := strings.TrimSpace(q)
		if strings.HasPrefix(trimmed, "/*") {
			if end := strings.Index(trimmed, "*/"); end >= 0 {
				q = trimmed[end+2:]
				continue
			}
		}
		q = trimmed
		break
	}
	q = strings.Join(strings.Fields(q), " ")
	const limit = 160
	if len(q) > limit {
		q = q[:limit] + "..."
	}
	return q
}
