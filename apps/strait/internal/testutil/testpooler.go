//go:build integration

package testutil

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// PgBouncerImage is the pooler the tests put in front of PostgreSQL.
const PgBouncerImage = "edoburu/pgbouncer:v1.26.1-p0"

const (
	poolerPort = "6432/tcp"
	// appRole is the role a deployment's server connects as, which row level
	// security holds to one project.
	appRole         = "strait_app"
	appRolePassword = "strait-app-test"
	// sharedPoolerConns is how many server connections the shared pooler opens for
	// one database: fewer than the pools of the tests hold clients, so statements of
	// different clients meet on one server session.
	sharedPoolerConns = 6
)

// PoolerConfig describes a PgBouncer.
type PoolerConfig struct {
	// Upstream is the host of the server behind it, as another container reaches it.
	Upstream string
	// Users maps each role that may connect to its password. The pooler uses the
	// same ones on the server.
	Users map[string]string
	// Conns is how many server connections it opens for one database and role.
	Conns int
	// PreparedStatements makes it track the prepared statements of the protocol
	// (max_prepared_statements), which DB_PGBOUNCER_PREPARED_STATEMENTS needs.
	// Without it a statement prepared by one client is unknown to the server
	// connection of its next transaction.
	PreparedStatements bool
}

// Pooler is a PgBouncer in transaction mode.
type Pooler struct {
	container testcontainers.Container
	addr      string
	users     map[string]string
}

// StartPooler starts a pooler. The caller ends it with Terminate.
func StartPooler(ctx context.Context, cfg PoolerConfig) (*Pooler, error) {
	return startPooler(ctx, cfg)
}

func startPooler(ctx context.Context, cfg PoolerConfig, opts ...testcontainers.ContainerCustomizer) (*Pooler, error) {
	trackedStatements := 0
	if cfg.PreparedStatements {
		trackedStatements = 200
	}
	ini := fmt.Sprintf(`[databases]
* = host=%s port=5432

[pgbouncer]
listen_addr = 0.0.0.0
listen_port = 6432
auth_type = plain
auth_file = /etc/pgbouncer/userlist.txt
pool_mode = transaction
default_pool_size = %d
max_client_conn = 500
max_prepared_statements = %d
server_idle_timeout = 10
ignore_startup_parameters = extra_float_digits
`, cfg.Upstream, cfg.Conns, trackedStatements)
	var userlist strings.Builder
	for _, user := range slices.Sorted(maps.Keys(cfg.Users)) {
		fmt.Fprintf(&userlist, "%q %q\n", user, cfg.Users[user])
	}

	opts = append([]testcontainers.ContainerCustomizer{
		testcontainers.WithExposedPorts(poolerPort),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: strings.NewReader(ini), ContainerFilePath: "/etc/pgbouncer/pgbouncer.ini", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: strings.NewReader(userlist.String()), ContainerFilePath: "/etc/pgbouncer/userlist.txt", FileMode: 0o644},
		),
		testcontainers.WithWaitStrategy(wait.ForListeningPort(poolerPort).WithStartupTimeout(time.Minute)),
	}, opts...)
	container, err := testcontainers.Run(ctx, PgBouncerImage, opts...)
	if err != nil {
		return nil, fmt.Errorf("start pooler: %w", err)
	}
	p := &Pooler{container: container, users: maps.Clone(cfg.Users)}
	host, err := container.Host(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("get pooler host: %w", err), p.Terminate(ctx))
	}
	port, err := container.MappedPort(ctx, poolerPort)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("get pooler port: %w", err), p.Terminate(ctx))
	}
	p.addr = net.JoinHostPort(host, port.Port())
	return p, nil
}

// URL is the connection string of a database through the pooler, as one of its users.
func (p *Pooler) URL(user, database string) string {
	u := url.URL{
		Scheme: "postgres", User: url.UserPassword(user, p.users[user]),
		Host: p.addr, Path: "/" + database, RawQuery: "sslmode=disable",
	}
	return u.String()
}

// Terminate removes the pooler.
func (p *Pooler) Terminate(ctx context.Context) error {
	return p.container.Terminate(ctx)
}

// PoolerProtocol says whether the suite runs the code under test through a pooler,
// and how, by STRAIT_TEST_POOLER: "prepared" with prepared statements, which the
// pooler tracks, "unprepared" without them. ok is false when the variable is unset.
func PoolerProtocol() (prepared, ok bool, err error) {
	switch value := os.Getenv("STRAIT_TEST_POOLER"); value {
	case "":
		return false, false, nil
	case "prepared":
		return true, true, nil
	case "unprepared":
		return false, true, nil
	default:
		return false, false, fmt.Errorf("STRAIT_TEST_POOLER is %q: want prepared or unprepared", value)
	}
}

var (
	sharedPoolersMu sync.Mutex
	// sharedPoolers holds one pooler that tracks prepared statements and one that
	// does not, each started when first asked for.
	sharedPoolers = map[bool]*Pooler{}
)

// AppPoolerURL is the connection string of a database on the shared server through a
// shared transaction-mode pooler, as the application role. prepared says whether the
// pooler tracks prepared statements.
func (tdb *TestDB) AppPoolerURL(ctx context.Context, prepared bool) (string, error) {
	u, err := url.Parse(tdb.ConnStr)
	if err != nil {
		return "", fmt.Errorf("parse test database url: %w", err)
	}
	pooler, err := sharedPooler(ctx, prepared)
	if err != nil {
		return "", err
	}
	pooled := pooler.URL(appRole, strings.TrimPrefix(u.Path, "/"))
	if err := WaitForPostgres(ctx, pooled); err != nil {
		return "", fmt.Errorf("wait for the pooler: %w", err)
	}
	return pooled, nil
}

// sharedPooler returns the pooler in front of the shared server. It lives as long as
// the shared server does (see sharedContainerReuse).
func sharedPooler(ctx context.Context, prepared bool) (*Pooler, error) {
	shared, err := getSharedPostgres(ctx)
	if err != nil {
		return nil, err
	}
	sharedPoolersMu.Lock()
	defer sharedPoolersMu.Unlock()
	if pooler := sharedPoolers[prepared]; pooler != nil {
		return pooler, nil
	}
	if err := letAppRoleLogIn(ctx, shared.ConnStr); err != nil {
		return nil, err
	}
	upstream, err := shared.Container.ContainerIP(ctx)
	if err != nil {
		return nil, fmt.Errorf("get shared postgres address: %w", err)
	}
	// The server's address is part of the name, so a pooler is never reused for another.
	pooler, err := startPooler(ctx, PoolerConfig{
		Upstream: upstream, Users: map[string]string{appRole: appRolePassword}, Conns: sharedPoolerConns,
		PreparedStatements: prepared,
	}, sharedContainerReuse(fmt.Sprintf("pgbouncer-%t-%s", prepared, upstream)))
	if err != nil {
		return nil, err
	}
	sharedPoolers[prepared] = pooler
	return pooler, nil
}

// letAppRoleLogIn gives the application role, which the other tests only assume, a
// password. Two processes that alter one role at once fail, so they take turns.
func letAppRoleLogIn(ctx context.Context, connStr string) error {
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		return fmt.Errorf("connect to shared postgres: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, appRole); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, fmt.Sprintf(`ALTER ROLE %s LOGIN PASSWORD '%s'`, appRole, appRolePassword))
		return err
	})
	if err != nil {
		return fmt.Errorf("let role %s log in: %w", appRole, err)
	}
	return nil
}
