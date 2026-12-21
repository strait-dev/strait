//go:build crash

package crash

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"strait/internal/scheduler"
)

// ThreeEngines is one API process and three engine processes.
func ThreeEngines() []ProcessSpec {
	return append(DefaultProcesses(), ProcessSpec{Name: "engine-3", Mode: ModeEngine})
}

// singletonLock returns the advisory lock key of the singleton with this name.
func singletonLock(name string) int64 {
	for _, s := range scheduler.Singletons() {
		if s.Name == name {
			return s.LockID
		}
	}
	panic(fmt.Sprintf("crash harness: no singleton is named %q", name))
}

// SessionOwners tells which process opened a server session: each process reaches
// Postgres through a proxy of its own.
type SessionOwners struct {
	s       *Stack
	proxies map[*Process]*PostgresProxy
}

// ProxyEach puts a PostgresProxy in front of each of procs, which restarts them.
func (s *Stack) ProxyEach(ctx context.Context, procs ...*Process) (*SessionOwners, error) {
	owners := &SessionOwners{s: s, proxies: make(map[*Process]*PostgresProxy, len(procs))}
	for _, p := range procs {
		proxy, err := s.ProxyPostgresOf(ctx, p)
		if err != nil {
			return nil, err
		}
		owners.proxies[p] = proxy
	}
	return owners, nil
}

// SingletonHolder is the process that holds a singleton's lock, and its session.
type SingletonHolder struct {
	Process *Process
	Backend int32
}

// holderPoll is the pause between two looks for a holder: a pass may hold its lock for a
// few milliseconds only.
const holderPoll = time.Millisecond

// WaitHolder watches the lock until a process that accept takes holds it. accept may be
// nil. The holder was seen at most one look ago, so a pass of a few milliseconds may be
// over when it returns.
func (o *SessionOwners) WaitHolder(ctx context.Context, lockID int64, accept func(*Process) bool) (SingletonHolder, error) {
	for {
		var backend int32
		err := o.s.DB.QueryRow(ctx, `
			SELECT pid FROM pg_locks
			WHERE locktype = 'advisory' AND granted AND objsubid = 1
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			  AND (classid::bigint << 32) | objid::bigint = $1`, lockID).Scan(&backend)
		switch {
		case err == nil:
			if p := o.owner(backend); p != nil && (accept == nil || accept(p)) {
				return SingletonHolder{Process: p, Backend: backend}, nil
			}
		case !errors.Is(err, pgx.ErrNoRows):
			return SingletonHolder{}, fmt.Errorf("look for the holder of lock %d: %w", lockID, err)
		}
		if err := sleepCtx(ctx, holderPoll); err != nil {
			return SingletonHolder{}, fmt.Errorf("no process took lock %d: %w", lockID, err)
		}
	}
}

// SilenceSession ends a session on the server while its process is not told: the process
// believes that it holds the session's lock until its ping times out.
func (o *SessionOwners) SilenceSession(ctx context.Context, h SingletonHolder) error {
	if !o.proxies[h.Process].Silence(h.Backend) {
		return fmt.Errorf("session %d of %s is over", h.Backend, h.Process.Name())
	}
	return o.s.TerminateBackend(ctx, h.Backend)
}

// owner returns the process whose session this is, or nil.
func (o *SessionOwners) owner(backend int32) *Process {
	for p, proxy := range o.proxies {
		if proxy.Owns(backend) {
			return p
		}
	}
	return nil
}

// Metric sums the samples of one metric name on the process's metrics endpoint. A name it
// does not report is 0.
func (s *Stack) Metric(ctx context.Context, p *Process, name string) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.BaseURL()+"/metrics", http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("build metrics request: %w", err)
	}
	req.Header.Set("X-Internal-Secret", s.InternalSecret())
	resp, err := s.HTTPClient().Do(req)
	if err != nil {
		return 0, fmt.Errorf("read the metrics of %s: %w", p.Name(), err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("read the metrics of %s: status %d", p.Name(), resp.StatusCode)
	}
	return sumMetric(resp.Body, name)
}

func sumMetric(text io.Reader, name string) (float64, error) {
	var sum float64
	lines := bufio.NewScanner(text)
	lines.Buffer(nil, maxBodyBytes)
	for lines.Scan() {
		sample, ok := strings.CutPrefix(lines.Text(), name)
		if !ok || !strings.HasPrefix(sample, "{") && !strings.HasPrefix(sample, " ") {
			continue
		}
		value := sample[strings.LastIndexByte(sample, ' ')+1:]
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return 0, fmt.Errorf("metric %s: %w", name, err)
		}
		sum += v
	}
	if err := lines.Err(); err != nil {
		return 0, fmt.Errorf("read metric %s: %w", name, err)
	}
	return sum, nil
}
