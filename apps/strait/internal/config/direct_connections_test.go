package config

import (
	"maps"
	"slices"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// DB-163: only an api process may go through a transaction-mode pooler. The other
// modes keep leader locks, listening sessions and startup settings in the sessions
// of their pools, so a pooler would let two processes lead at once.
func TestOnlyAPIModeMayUseAPooler(t *testing.T) {
	const (
		direct  = "postgres://u:s3cretpw@db.example:5432/strait?sslmode=require"
		pooled  = "postgres://u:s3cretpw@db.example:6432/strait?sslmode=require"
		pooled2 = "host=db.example port=6543 user=u password=s3cretpw dbname=strait sslmode=require"
	)
	type env map[string]string
	pooler := func(more env) env {
		out := env{"DB_PGBOUNCER_MODE": "true"}
		maps.Copy(out, more)
		return out
	}

	for _, tc := range []struct {
		name  string
		modes []string
		env   env
		// refused is what the error says, nothing when the process may start.
		refused []string
	}{
		{name: "a direct database", modes: Modes(), env: env{"DATABASE_URL": direct}},
		{name: "a direct database named twice", modes: Modes(), env: env{"DATABASE_URL": direct, "DATABASE_DIRECT_URL": direct}},
		{
			name: "pooler mode beside a direct URL", modes: []string{ModeAPI},
			env: pooler(env{"DATABASE_URL": pooled, "DATABASE_DIRECT_URL": direct}),
		},
		{
			name: "a pooler on a port of its own", modes: []string{ModeAPI},
			env: pooler(env{"DATABASE_URL": direct, "DATABASE_DIRECT_URL": direct}),
		},
		{
			name: "the platform role through the pooler", modes: []string{ModeAPI},
			env: pooler(env{"DATABASE_URL": pooled, "DATABASE_PLATFORM_URL": pooled, "DATABASE_DIRECT_URL": direct}),
		},
		{
			name: "pooler mode without a direct URL", modes: []string{ModeAPI},
			env: pooler(env{"DATABASE_URL": pooled}), refused: []string{"DATABASE_DIRECT_URL is required"},
		},
		{
			name: "a pooler port without pooler mode", modes: []string{ModeAPI},
			env:     env{"DATABASE_URL": pooled, "DATABASE_DIRECT_URL": direct},
			refused: []string{"DATABASE_URL is on connection pooler port 6432", "DB_PGBOUNCER_MODE"},
		},
		{
			name: "pooler mode", modes: []string{ModeEngine, ModeGateway, ModeAll},
			env:     pooler(env{"DATABASE_URL": direct, "DATABASE_DIRECT_URL": direct}),
			refused: []string{"DB_PGBOUNCER_MODE is for api mode only"},
		},
		{
			name: "a pooler port in a URL", modes: []string{ModeEngine, ModeGateway, ModeAll},
			env:     env{"DATABASE_URL": pooled, "DATABASE_DIRECT_URL": direct},
			refused: []string{"DATABASE_URL is on connection pooler port 6432", "only api mode may use a pooler"},
		},
		{
			name: "a pooler port in a keyword string", modes: []string{ModeEngine, ModeGateway, ModeAll},
			env: env{"DATABASE_URL": pooled2, "DATABASE_DIRECT_URL": direct}, refused: []string{"DATABASE_URL is on connection pooler port 6543"},
		},
		{
			name: "the platform role through a pooler", modes: []string{ModeEngine, ModeGateway, ModeAll},
			env: env{"DATABASE_URL": direct, "DATABASE_PLATFORM_URL": pooled}, refused: []string{"DATABASE_PLATFORM_URL is on connection pooler port 6432"},
		},
		{
			name: "the purge role through a pooler", modes: []string{ModeEngine, ModeGateway, ModeAll},
			env: env{"DATABASE_URL": direct, "DATABASE_PURGE_URL": pooled}, refused: []string{"DATABASE_PURGE_URL is on connection pooler port 6432"},
		},
		{
			name: "a direct URL that is a pooler", modes: Modes(),
			env: env{"DATABASE_URL": direct, "DATABASE_DIRECT_URL": pooled}, refused: []string{"DATABASE_DIRECT_URL is on connection pooler port 6432"},
		},
	} {
		for _, mode := range tc.modes {
			t.Run("DB-163 "+mode+" with "+tc.name, func(t *testing.T) {
				setRequiredEnv(t)
				for name, value := range tc.env {
					t.Setenv(name, value)
				}

				_, err := LoadForMode(mode)

				if len(tc.refused) == 0 {
					require.NoError(t, err)
					return
				}
				require.Error(t, err)
				for _, says := range tc.refused {
					assert.Contains(t, err.Error(), says)
				}
				assert.NotContains(t, err.Error(), "s3cretpw")
			})
		}
	}
}

// DB-163: the port check reads a connection string the way the driver connects with
// it. A port the check misses would let a pooler through.
func TestPoolerPortReadsWhatTheDriverDoes(t *testing.T) {
	t.Parallel()

	for _, databaseURL := range []string{
		"postgres://u:p@db.example/strait",
		"postgres://u:p@db.example:5432/strait",
		"postgres://u:p@db.example:6432/strait",
		"postgresql://u:p@db.example:6543/strait",
		"postgres://u:p@[::1]:6432/strait",
		"postgres://u:p@a.example:5432,b.example:6432/strait",
		"postgres://u:p@db.example:5432/strait?port=6432",
		"postgres://u:p@db.example:6432/strait?port=5432",
		"postgres://u:6432@db.example:5432/strait",
		"host=db.example port=6432 user=u dbname=strait",
		"host=db.example port = '6432' user=u dbname=strait",
		"port=6432 host=db.example port=5432 user=u dbname=strait",
		"host=a.example,b.example port=5432,6543 user=u dbname=strait",
		"host=db.example user=u dbname=strait application_name=port6432",
		"host=db.example user=u dbname=strait",
	} {
		parsed, err := pgconn.ParseConfig(databaseURL)
		require.NoError(t, err, databaseURL)
		ports := []uint16{parsed.Port}
		for _, fallback := range parsed.Fallbacks {
			ports = append(ports, fallback.Port)
		}
		want := ""
		if i := slices.IndexFunc(ports, IsPoolerPort); i >= 0 {
			want = strconv.Itoa(int(ports[i]))
		}

		assert.Equal(t, want, poolerPort(databaseURL), databaseURL)
	}
	assert.Empty(t, poolerPort("postgres://u:p@%zz:6432/strait"), "a string the driver cannot parse")
	assert.Empty(t, poolerPort(""))
}
