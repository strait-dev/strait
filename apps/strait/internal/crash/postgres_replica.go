//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"strait/internal/testutil"
)

// The names of a pair: the primary's host on the pair's network, the standby's
// application_name, which synchronous_standby_names matches, and its physical
// replication slot.
const (
	pairPrimaryHost = "primary"
	pairStandbyName = "pair_standby"
	pairStandbySlot = "pair_standby_slot"
)

// The server user, password, and first database of both servers of a pair.
const (
	pairUser     = "test"
	pairPassword = "test"
	pairDatabase = "testdb"
)

const (
	postgresPort     = "5432/tcp"
	pairStartWait    = 3 * time.Minute
	pairStreamWait   = time.Minute
	pairPromoteWait  = time.Minute
	pairAdminMaxConn = 2
)

// pairReplicationAccess lets the standby stream: the image's own rule covers
// every database but not replication connections.
const pairReplicationAccess = `echo 'host replication ` + pairUser + ` all scram-sha-256' >> "$PGDATA/pg_hba.conf"`

// pairStandbyStart copies the primary and runs the copy as its standby. Its
// arguments are the server's command line. The copy creates the replication slot
// and writes the connection settings it used into the standby's configuration.
const pairStandbyStart = `set -eu
pg_basebackup --dbname="host=` + pairPrimaryHost + ` user=` + pairUser + ` password=` + pairPassword + ` application_name=` + pairStandbyName + `" \
	--pgdata="$PGDATA" --write-recovery-conf --create-slot --slot=` + pairStandbySlot + ` --wal-method=stream --checkpoint=fast
exec "$@"`

// PairConfig describes a PostgresPair.
type PairConfig struct {
	// Async leaves the standby out of synchronous_standby_names, so the primary
	// acknowledges a commit that the standby does not have yet.
	Async bool
}

// PostgresPair is the production database topology: a primary that streams to one
// hot standby over a physical replication slot, and Proxy in front, the address
// clients keep across a failover. Unless PairConfig.Async is set the standby is
// synchronous and synchronous_commit is on, so a commit the primary acknowledged
// is on the standby too.
//
// A failover is KillPrimary and then PromoteStandby. The killed server never
// comes back, so the promoted one needs no protection from it.
type PostgresPair struct {
	// Proxy is what every client of the pair connects to, the harness included.
	Proxy *PostgresProxy

	net     *testcontainers.DockerNetwork
	primary *postgres.PostgresContainer
	standby *testcontainers.DockerContainer
	// primaryHost and standbyHost are each server's own host:port.
	primaryHost string
	standbyHost string
	admin       *pgxpool.Pool
}

// StartOnPair is Start with the stack's database on a PostgresPair of its own
// instead of the shared container. The pair goes away with the test.
func StartOnPair(tb testing.TB, cfg Config, pairCfg PairConfig) (*Stack, *PostgresPair) {
	tb.Helper()
	pair, err := newPostgresPair(tb.Context(), pairCfg)
	if err != nil {
		tb.Fatalf("crash harness: %v", err)
	}
	// Registered before the stack's own cleanup, so the stack stops first.
	tb.Cleanup(pair.close)
	cfg.postgres = &testutil.TestDB{Pool: pair.admin, ConnStr: pairURL(pair.Proxy.Addr())}
	return Start(tb, cfg), pair
}

func newPostgresPair(ctx context.Context, cfg PairConfig) (*PostgresPair, error) {
	pair := &PostgresPair{}
	if err := pair.start(ctx, cfg); err != nil {
		pair.close() //nolint:contextcheck // the containers go even when ctx is what ended the start
		return nil, err
	}
	return pair, nil
}

// KillPrimary ends the primary's container with SIGKILL, with no shutdown and no
// last WAL sent, and cuts the proxy. The server is gone when it returns, and may
// have committed until then.
func (p *PostgresPair) KillPrimary(ctx context.Context) error {
	out, err := exec.CommandContext(ctx, "docker", "kill", "--signal=KILL", p.primary.GetContainerID()).CombinedOutput() //nolint:gosec // the id of a container this harness started
	if err != nil {
		return fmt.Errorf("kill the primary: %w: %s", err, strings.TrimSpace(string(out)))
	}
	p.Proxy.Cut()
	return nil
}

// PromoteStandby makes the standby the primary, waits until it takes writes, and
// repoints the proxy to it.
func (p *PostgresPair) PromoteStandby(ctx context.Context) error {
	err := onServer(ctx, p.standbyHost, func(conn *pgx.Conn) error {
		var promoted bool
		if err := conn.QueryRow(ctx, `SELECT pg_promote(true, $1)`, int(pairPromoteWait.Seconds())).Scan(&promoted); err != nil {
			return err
		}
		if !promoted {
			return fmt.Errorf("still a standby after %s", pairPromoteWait)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("promote the standby: %w", err)
	}
	p.Proxy.Repoint(p.standbyHost)
	return nil
}

// StopStreaming disconnects the standby from the primary, as a network that
// delays replication would: what the primary commits from here on is not on the
// standby. Only an asynchronous primary goes on committing.
func (p *PostgresPair) StopStreaming(ctx context.Context) error {
	err := onServer(ctx, p.standbyHost, func(conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, `ALTER SYSTEM SET primary_conninfo = ''`); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, `SELECT pg_reload_conf()`); err != nil {
			return err
		}
		streaming, _, err := pollUntil(ctx, pairStreamWait, func(ctx context.Context) (bool, error) {
			var up bool
			err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_wal_receiver)`).Scan(&up)
			return up, err
		}, func(up bool) bool { return !up })
		if err == nil && streaming {
			err = errors.New("the WAL receiver is still running")
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("stop the standby's streaming: %w", err)
	}
	return nil
}

// start brings the pair up. The caller closes what a failed start left.
func (p *PostgresPair) start(ctx context.Context, cfg PairConfig) error {
	var err error
	if p.net, err = network.New(ctx); err != nil {
		return fmt.Errorf("create the network of the postgres pair: %w", err)
	}
	if err := p.startPrimary(ctx); err != nil {
		return err
	}
	if err := p.startStandby(ctx); err != nil {
		return err
	}
	if err := p.waitStreaming(ctx, cfg.Async); err != nil {
		return err
	}
	if p.Proxy, err = newPostgresProxy(ctx, p.primaryHost); err != nil {
		return err
	}
	adminCfg, err := pgxpool.ParseConfig(pairURL(p.Proxy.Addr()))
	if err != nil {
		return fmt.Errorf("parse the postgres pair url: %w", err)
	}
	adminCfg.MaxConns = pairAdminMaxConn
	if p.admin, err = pgxpool.NewWithConfig(ctx, adminCfg); err != nil {
		return fmt.Errorf("open the admin pool of the postgres pair: %w", err)
	}
	return nil
}

func (p *PostgresPair) startPrimary(ctx context.Context) error {
	var err error
	p.primary, err = postgres.Run(ctx, testutil.PostgresImage,
		postgres.WithDatabase(pairDatabase),
		postgres.WithUsername(pairUser),
		postgres.WithPassword(pairPassword),
		testcontainers.WithCmd(testutil.PostgresCommand()...),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader:            strings.NewReader(pairReplicationAccess),
			ContainerFilePath: "/docker-entrypoint-initdb.d/replication.sh",
			FileMode:          0o755,
		}),
		network.WithNetwork([]string{pairPrimaryHost}, p.net),
		testcontainers.WithWaitStrategy(wait.ForMappedPort(postgresPort).WithStartupTimeout(pairStartWait)),
	)
	if err != nil {
		return fmt.Errorf("start the primary: %w", err)
	}
	if p.primaryHost, err = p.primary.PortEndpoint(ctx, postgresPort, ""); err != nil {
		return fmt.Errorf("read the primary's address: %w", err)
	}
	if err := testutil.WaitForPostgres(ctx, pairURL(p.primaryHost)); err != nil {
		return fmt.Errorf("wait for the primary: %w", err)
	}
	return nil
}

func (p *PostgresPair) startStandby(ctx context.Context) error {
	var err error
	p.standby, err = testcontainers.Run(ctx, testutil.PostgresImage,
		// Not the image's entrypoint, which would make a new cluster. The server
		// refuses to run as root.
		testcontainers.WithEntrypoint("setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups",
			"bash", "-c", pairStandbyStart, "standby"),
		testcontainers.WithCmd(testutil.PostgresCommand()...),
		testcontainers.WithExposedPorts(postgresPort),
		network.WithNetwork(nil, p.net),
		testcontainers.WithWaitStrategy(wait.ForMappedPort(postgresPort).WithStartupTimeout(pairStartWait)),
	)
	if err != nil {
		return fmt.Errorf("start the standby: %w", err)
	}
	if p.standbyHost, err = p.standby.PortEndpoint(ctx, postgresPort, ""); err != nil {
		return fmt.Errorf("read the standby's address: %w", err)
	}
	if err := testutil.WaitForPostgres(ctx, pairURL(p.standbyHost)); err != nil {
		return fmt.Errorf("wait for the standby: %w", err)
	}
	return nil
}

// waitStreaming waits until the standby streams, and unless async makes it the
// synchronous standby. The setting comes after the copy: a primary with no
// standby yet would hold every commit, and the standby would inherit it and wait
// for a standby of its own once promoted.
func (p *PostgresPair) waitStreaming(ctx context.Context, async bool) error {
	want := "sync"
	if async {
		want = "async"
	}
	err := onServer(ctx, p.primaryHost, func(conn *pgx.Conn) error {
		if !async {
			if _, err := conn.Exec(ctx, `ALTER SYSTEM SET synchronous_standby_names = '`+pairStandbyName+`'`); err != nil {
				return err
			}
			if _, err := conn.Exec(ctx, `SELECT pg_reload_conf()`); err != nil {
				return err
			}
		}
		state, _, err := pollUntil(ctx, pairStreamWait, func(ctx context.Context) (string, error) {
			var state string
			err := conn.QueryRow(ctx, `
				SELECT COALESCE((
					SELECT r.sync_state FROM pg_stat_replication r
					JOIN pg_replication_slots s ON s.active_pid = r.pid AND s.slot_name = $2 AND s.slot_type = 'physical'
					WHERE r.application_name = $1 AND r.state = 'streaming'), 'not streaming')`,
				pairStandbyName, pairStandbySlot).Scan(&state)
			return state, err
		}, func(state string) bool { return state == want })
		if err == nil && state != want {
			err = fmt.Errorf("the standby is %s, want %s", state, want)
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("wait for the standby to stream: %w", err)
	}
	return nil
}

func (p *PostgresPair) close() {
	if p.admin != nil {
		p.admin.Close()
	}
	if p.Proxy != nil {
		p.Proxy.Close()
	}
	// Nothing reads the result: the containers' reaper removes what stays behind.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if p.standby != nil {
		_ = p.standby.Terminate(ctx)
	}
	if p.primary != nil {
		_ = p.primary.Terminate(ctx)
	}
	if p.net != nil {
		_ = p.net.Remove(ctx)
	}
}

// pairURL is the address of the pair's first database on host, a host:port.
func pairURL(host string) string {
	u := url.URL{
		Scheme: "postgres", User: url.UserPassword(pairUser, pairPassword),
		Host: host, Path: "/" + pairDatabase, RawQuery: "sslmode=disable",
	}
	return u.String()
}

// onServer runs fn on one connection to the server at host, past the proxy.
func onServer(ctx context.Context, host string, fn func(*pgx.Conn) error) error {
	conn, err := pgx.Connect(ctx, pairURL(host))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	return fn(conn)
}
