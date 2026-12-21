//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/pipelines"
	"strait/internal/projects"
	"strait/internal/pubsub"
	"strait/internal/queue"
	"strait/internal/rest"
	"strait/internal/store"
	"strait/internal/workflows"
)

const internalSecret = "test-secret-value"

// harness is what the API server under load is built from. It follows the API
// path of `strait --mode all`: the configuration defaults, the request pools and
// the background pool sized as the server sizes them, the context-routed store
// with a transaction per request, secret sealing, pub/sub and the pipeline
// engine. Rate limits are off, because a load test sends everything from one
// address. Database admission control stays on, so a full pool sheds with 429 as
// it does in production.
type harness struct {
	config *config.Config
	pools  []*pgxpool.Pool
	db     *store.ScopedPool
	events *pubsub.RedisPublisher
	server *rest.Server
	http   *httptest.Server
	// analytics answers the analytics routes of the next server. Nil answers that there is no ClickHouse.
	analytics rest.AnalyticsStore
}

func newHarness(ctx context.Context) (*harness, error) {
	conf, err := loadConfig()
	if err != nil {
		return nil, err
	}
	plan := store.PlanPools(conf)
	h := &harness{config: conf}
	own, err := h.openPool(ctx, plan, plan.API)
	if err != nil {
		return nil, err
	}
	background, err := h.openPool(ctx, plan, plan.Background)
	if err != nil {
		h.close()
		return nil, err
	}
	h.db = store.NewScopedPool(own, background, plan.Background.SpansProjects())
	if plan.Trigger != plan.API {
		triggers, err := h.openPool(ctx, plan, plan.Trigger)
		if err != nil {
			h.close()
			return nil, err
		}
		h.db.WithTriggerPool(triggers)
	}
	return h, nil
}

// loadConfig is config.Load on the test containers, so a setting the API gains
// takes its default here instead of zero. The P0 tests start their server with an
// environment of its own, which these variables do not reach.
func loadConfig() (*config.Config, error) {
	for name, value := range map[string]string{
		"STRAIT_ENV":                  "development",
		"DATABASE_URL":                testEnv.DB.ConnStr,
		"REDIS_URL":                   fmt.Sprintf("redis://%s/%d", testEnv.Redis.Addr, testEnv.Redis.DB),
		"INTERNAL_SECRET":             internalSecret,
		"JWT_SIGNING_KEY":             testJWTSigningKey,
		"SECRET_ENCRYPTION_KEY":       testEncryptionKey,
		"RATE_LIMIT_REQUESTS":         "0",
		"TRIGGER_RATE_LIMIT_REQUESTS": "0",
	} {
		if err := os.Setenv(name, value); err != nil {
			return nil, fmt.Errorf("set %s: %w", name, err)
		}
	}
	return config.LoadForMode("")
}

func (h *harness) openPool(ctx context.Context, plan store.PoolPlan, class store.PoolClass) (*pgxpool.Pool, error) {
	for _, spec := range plan.Pools {
		if spec.Class != class {
			continue
		}
		poolConfig, err := store.NewClassPoolConfig(h.config, spec)
		if err != nil {
			return nil, err
		}
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			return nil, fmt.Errorf("%s pool: %w", class, err)
		}
		h.pools = append(h.pools, pool)
		return pool, nil
	}
	return nil, fmt.Errorf("no %s pool in the plan", class)
}

// start serves a new API server on the harness's pools.
func (h *harness) start() error {
	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString(h.config.SecretEncryptionKey))
	if err != nil {
		return fmt.Errorf("key provider: %w", err)
	}
	encryptor, err := crypto.NewKeyRotatorFromStrings(h.config.EncryptionKey)
	if err != nil {
		return fmt.Errorf("encryptor: %w", err)
	}
	auditKey, err := store.DeriveAuditSigningKey(h.config.InternalSecret)
	if err != nil {
		return fmt.Errorf("audit signing key: %w", err)
	}
	queries := store.NewWithContextRouting(h.db)
	queries.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))
	queries.SetSecretEncryptionKey(h.config.SecretEncryptionKey)
	queries.SetAuditSigningKey(auditKey)
	runs := queue.NewPgQueQueue(h.db, queue.NewPostgresRunWriter(h.db), queue.PgQueConfig{})
	// A server under load has served a trigger before. Without this, the first
	// burst on an empty server is refused while the queue route is set up.
	if err := runs.PrepareRoutes(context.Background(), []string{"http"}); err != nil {
		return fmt.Errorf("prepare queue route: %w", err)
	}
	engine := pipelines.NewPipelineEngine(queries, runs, slog.Default())
	callback := pipelines.NewStepCallback(queries, engine, slog.Default())
	client, err := pubsub.NewRedisClient(h.config.RedisURL, "", nil, pubsub.RedisPoolOptions{})
	if err != nil {
		return fmt.Errorf("redis client: %w", err)
	}
	h.events = pubsub.NewRedisPublisher(client)
	// Code-first workflows, built as the binary builds them, so the workflows route group is served.
	flows, err := workflows.New(workflows.Config{
		Store:    queries,
		CheckURL: httputil.AllowPrivate(h.config.AllowPrivateEndpoints).WithRequireTLS(h.config.EndpointRequireTLS).Validate,
		RunCreated: func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
			return runs.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
				RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
			})
		},
	})
	if err != nil {
		return fmt.Errorf("workflows: %w", err)
	}

	h.server = rest.NewServer(rest.ServerDeps{
		Config:           h.config,
		Store:            queries,
		Queue:            runs,
		TxPool:           h.db,
		PubSub:           h.events,
		Encryptor:        encryptor,
		PipelineEngine:   engine,
		PipelineCallback: callback,
		AnalyticsStore:   h.analytics,
		Workflows:        flows,
	})
	if err := h.server.SetRunControls(rest.RunControlsDeps{Store: queries, Queue: runs, Engine: engine, Callback: callback}); err != nil {
		return fmt.Errorf("run controls: %w", err)
	}
	h.http = httptest.NewServer(h.server)
	baseURL = h.http.URL
	return nil
}

// stop ends the server. It returns once the Record entries the server writes in
// the background are stored, which would otherwise deadlock with a truncate.
func (h *harness) stop() {
	if h.server == nil {
		return
	}
	h.http.Close()
	h.server.Close()
	_ = h.events.Close()
	h.server, h.http, h.events = nil, nil, nil
}

func (h *harness) close() {
	h.stop()
	for _, pool := range h.pools {
		pool.Close()
	}
}
