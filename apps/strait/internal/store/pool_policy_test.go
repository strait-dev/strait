package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
)

func defaultServerConfig(t *testing.T) *config.Config {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://u:p@db.example:5432/strait?sslmode=require")
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("ENCRYPTION_KEY", "0123456789abcdef0123456789abcdef")
	t.Setenv("STRAIT_ENV", "development")
	t.Setenv("INTERNAL_SECRET", "test-secret-value")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	cfg, err := config.LoadForMode("")
	require.NoError(t, err)
	return cfg
}

func TestDB086DefaultPoolCarriesTimeouts(t *testing.T) { //nolint:paralleltest // It sets environment variables.
	t.Run("DB-086 a pool built with no timeout settings still sets statement, lock and idle-in-transaction timeouts", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)

		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)

		params := pc.ConnConfig.RuntimeParams
		assert.Equal(t, "30000", params["statement_timeout"])
		assert.Equal(t, "30000", params["idle_in_transaction_session_timeout"])
		assert.Equal(t, "5000", params["lock_timeout"])
	})

	t.Run("DB-086 a timeout in the DATABASE_URL query is replaced by the configured one", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		cfg.DatabaseURL += "&statement_timeout=999999999"

		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)

		assert.Equal(t, "30000", pc.ConnConfig.RuntimeParams["statement_timeout"])
	})

	t.Run("DB-086 behind a transaction-mode pooler the pool sends no startup timeouts and issues no session SET", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		cfg.DBPgBouncerMode = true
		cfg.DBPgBouncerPrepared = true
		cfg.DBTransactionTimeout = 5 * time.Second

		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)

		for _, name := range poolTimeoutSettings {
			assert.NotContains(t, pc.ConnConfig.RuntimeParams, name)
		}
		assert.Nil(t, pc.AfterConnect)
		assert.Equal(t, pgx.QueryExecModeCacheStatement, pc.ConnConfig.DefaultQueryExecMode)
	})

	t.Run("DB-074 a pooler that tracks no prepared statements gets none", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		cfg.DBPgBouncerMode = true

		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)

		assert.Equal(t, pgx.QueryExecModeCacheDescribe, pc.ConnConfig.DefaultQueryExecMode)
	})

	t.Run("DB-086 a pool outside a pooler sets transaction_timeout after connecting", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		cfg.DBTransactionTimeout = 5 * time.Second

		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)

		assert.NotNil(t, pc.AfterConnect)
	})

	t.Run("DB-086 the pool takes its size and lifetimes from the config", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		cfg.DBMaxConns = 7
		cfg.DBMinConns = 2

		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)

		assert.Equal(t, int32(7), pc.MaxConns)
		assert.Equal(t, int32(2), pc.MinConns)
		assert.Equal(t, cfg.DBMaxConnLifetime, pc.MaxConnLifetime)
	})

	t.Run("DB-086 transaction_timeout is set after connecting when configured", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		pc, err := NewPoolConfig(cfg)
		require.NoError(t, err)
		assert.NotNil(t, pc.AfterConnect)

		cfg.DBTransactionTimeout = 0
		pc, err = NewPoolConfig(cfg)
		require.NoError(t, err)
		assert.Nil(t, pc.AfterConnect)
	})

	t.Run("DB-086 an unparseable DATABASE_URL is an error that does not echo the password", func(t *testing.T) { //nolint:paralleltest // It sets environment variables.
		cfg := defaultServerConfig(t)
		cfg.DatabaseURL = "postgres://u:hunter2-pw@host:notaport/db"

		_, err := NewPoolConfig(cfg)

		require.Error(t, err)
		assert.NotContains(t, err.Error(), "hunter2-pw")
	})
}

// databaseOpenerAllowed lists the only files of the application that open a
// database connection or pool configuration without NewPoolConfig. A pool built
// from any other configuration would run without the default timeouts.
var databaseOpenerAllowed = map[string]string{
	"internal/store/pool.go":                      "the one place a pool configuration is built",
	"cmd/strait/migrate.go":                       "migration connection: DDL and index builds must not meet a statement timeout; it sets lock_timeout itself",
	"internal/store/migrate.go":                   "startup migration connection, same policy as cmd/strait/migrate.go",
	"internal/queue/notify.go":                    "dedicated LISTEN connection: no transactions and no long statements",
	"internal/store/event_outbox_listener.go":     "dedicated LISTEN and leader-lock session: one-row statements, and its fence wait ends with the relay pass, which runs under the pool timeouts",
	"internal/store/timers.go":                    "dedicated LISTEN and leader-lock session of the timer leader: one-row statements only",
	"internal/store/workflow_job_dependencies.go": "dedicated LISTEN session for new job dependencies: no statements but LISTEN and ping",
	"internal/crash/":                             "crash harness",
	"internal/loadtest/":                          "load test harness",
	"internal/testutil/":                          "test database setup",
	"internal/clickhouse/":                        "ClickHouse, not Postgres",
	"test/":                                       "load test harness",
}

func TestDB087EveryPoolGoesThroughNewPoolConfig(t *testing.T) {
	t.Parallel()
	t.Run("DB-087 no application file opens a pgx pool or connection outside the allowlist", func(t *testing.T) {
		t.Parallel()
		root := filepath.Join("..", "..")
		var offenders []string
		scanned := 0
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				if n := d.Name(); n == "node_modules" || n == "testdata" || n == ".git" {
					return fs.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, relErr := filepath.Rel(root, path)
			require.NoError(t, relErr)
			rel = filepath.ToSlash(rel)
			for prefix := range databaseOpenerAllowed {
				if rel == prefix || (strings.HasSuffix(prefix, "/") && strings.HasPrefix(rel, prefix)) {
					return nil
				}
			}
			file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			require.NoError(t, parseErr)
			scanned++
			ast.Inspect(file, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, ok := sel.X.(*ast.Ident)
				if !ok {
					return true
				}
				switch pkg.Name + "." + sel.Sel.Name {
				case "pgxpool.New", "pgxpool.ParseConfig", "pgx.Connect", "pgx.ParseConfig", "sql.Open":
					offenders = append(offenders, rel+": "+pkg.Name+"."+sel.Sel.Name)
				}
				return true
			})
			return nil
		})
		require.NoError(t, err)
		require.Greater(t, scanned, 100)
		assert.Empty(t, offenders, "build the pool configuration with store.NewPoolConfig so it carries the default timeouts")
	})

	t.Run("DB-087 every allowlist entry names a file or directory that exists", func(t *testing.T) {
		t.Parallel()
		root := filepath.Join("..", "..")
		for entry := range databaseOpenerAllowed {
			matches, _ := filepath.Glob(filepath.Join(root, strings.TrimSuffix(entry, "/")))
			assert.NotEmpty(t, matches, "allowlist entry %s does not exist", entry)
		}
	})
}
