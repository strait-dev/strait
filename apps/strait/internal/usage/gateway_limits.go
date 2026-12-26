package usage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// GatewayLimitsRefreshInterval is how long a change of a project's limits takes to reach
	// its open streams, at most.
	GatewayLimitsRefreshInterval = 10 * time.Second
	gatewayLimitsReadTimeout     = 2 * time.Second
	// gatewayLimitsIdle is how long the last known limits of a project nobody uses are kept.
	gatewayLimitsIdle = 10 * time.Minute
)

// GatewayLimitStore reads the gateway limits projects have in their settings.
type GatewayLimitStore interface {
	GetGatewayLimits(ctx context.Context, scope store.ProjectScope) (domain.GatewayLimitSettings, error)
	ListGatewayLimits(ctx context.Context, system store.SystemScope, projectIDs []string) (map[string]domain.GatewayLimitSettings, error)
}

// GatewayLimits answers the limits of worker streams, of their messages and of serve()
// callbacks: the project's setting, else USAGE_LIMITS, else the built-in default. Answers come
// from memory. A project is read when it is first used and then again by Refresh; a failed read
// keeps the last known value, and without one the limits are those of a project with no setting.
type GatewayLimits struct {
	svc   *Service
	store GatewayLimitStore

	mu       sync.Mutex
	projects map[string]*gatewayProject
}

// gatewayProject is what is known of one project's limits.
type gatewayProject struct {
	load     sync.Once
	settings atomic.Pointer[domain.GatewayLimitSettings]
	// messages is the message limit in effect, zero for none. It is read for each message.
	messages atomic.Int64

	// holders and usedAt are guarded by GatewayLimits.mu.
	holders int
	usedAt  time.Time
}

// gatewayLimit is one limit in effect.
type gatewayLimit struct {
	// value is what the project may use. Warn mode reports a use past it.
	value int64
	// enforced is what is refused past. It is value in enforce mode. The other modes keep
	// the built-in default as a guard, so switching limits off never opens the gateway.
	enforced  int64
	unlimited bool
}

// NewGatewayLimits returns the limits over svc. Refresh keeps them current.
func NewGatewayLimits(svc *Service, limits GatewayLimitStore) *GatewayLimits {
	return &GatewayLimits{svc: svc, store: limits, projects: make(map[string]*gatewayProject)}
}

// Refresh reads the limits of the projects in use again. Call it every
// GatewayLimitsRefreshInterval with a ctx that reaches every project's settings.
func (g *GatewayLimits) Refresh(ctx context.Context) {
	inUse := g.inUse()
	if len(inUse) == 0 {
		return
	}
	ids := make([]string, 0, len(inUse))
	for id := range inUse {
		ids = append(ids, id)
	}
	ctx, cancel := context.WithTimeout(ctx, gatewayLimitsReadTimeout)
	defer cancel()
	settings, err := g.store.ListGatewayLimits(ctx, store.NewSystemScope("gateway_limits"), ids)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			g.svc.logger.WarnContext(ctx, "gateway limits could not be read; keeping the last known ones", "projects", len(ids), "error", err)
		}
		return
	}
	for id, project := range inUse {
		g.set(id, project, settings[id])
	}
}

// inUse drops the projects that have been idle and returns the others.
func (g *GatewayLimits) inUse() map[string]*gatewayProject {
	now := g.svc.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	inUse := make(map[string]*gatewayProject, len(g.projects))
	for id, project := range g.projects {
		if project.holders == 0 && now.Sub(project.usedAt) >= gatewayLimitsIdle {
			delete(g.projects, id)
			continue
		}
		inUse[id] = project
	}
	return inUse
}

// use returns the project's limits, reading them when they were never read. holders is added
// to what keeps them in memory.
func (g *GatewayLimits) use(ctx context.Context, projectID string, holders int) *gatewayProject {
	g.mu.Lock()
	project := g.projects[projectID]
	if project == nil {
		project = &gatewayProject{}
		g.set(projectID, project, domain.GatewayLimitSettings{})
		g.projects[projectID] = project
	}
	project.holders += holders
	project.usedAt = g.svc.now()
	g.mu.Unlock()

	// One caller reads and the others wait for it. A read that fails is left to Refresh, so a
	// database that is away delays a burst of connects once.
	project.load.Do(func() {
		settings, err := g.read(ctx, projectID)
		if err != nil {
			g.svc.logger.WarnContext(ctx, "gateway limits could not be read; using the defaults", "project_id", projectID, "error", err)
			return
		}
		g.set(projectID, project, settings)
	})
	return project
}

func (g *GatewayLimits) read(ctx context.Context, projectID string) (domain.GatewayLimitSettings, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return domain.GatewayLimitSettings{}, err
	}
	// The answer is for every caller, so the first one leaving does not end the read.
	ctx = store.ProjectScopedContext(context.WithoutCancel(ctx), projectID)
	ctx, cancel := context.WithTimeout(ctx, gatewayLimitsReadTimeout)
	defer cancel()
	return g.store.GetGatewayLimits(ctx, scope)
}

// leave ends one hold.
func (g *GatewayLimits) leave(project *gatewayProject) {
	g.mu.Lock()
	defer g.mu.Unlock()
	project.holders--
	project.usedAt = g.svc.now()
}

func (g *GatewayLimits) set(projectID string, project *gatewayProject, settings domain.GatewayLimitSettings) {
	project.settings.Store(&settings)
	rate := g.resolve(projectID, LimitWorkerMessagesPerSecond, settings.WorkerMessagesPerSecond).rate()
	if rate > 0 {
		rate = max(rate, domain.MinWorkerMessagesPerSecond)
	}
	project.messages.Store(rate)
}

// resolve returns the limit in effect for key, given the project's setting.
func (g *GatewayLimits) resolve(projectID string, key LimitKey, setting int64) gatewayLimit {
	builtin, _ := domain.BuiltinUsageLimit(key)
	limit, configured := domain.UsageLimit{Value: setting}, setting > 0
	if !configured {
		limit, configured = g.svc.limits.Configured(projectID, key)
	}
	if !configured {
		limit = builtin
	}
	enforced := limit.Value
	if g.svc.Mode() != ModeEnforce {
		enforced = max(limit.Value, builtin.Value)
	}
	return gatewayLimit{value: limit.Value, enforced: enforced, unlimited: limit.Unlimited}
}

// rate is the enforced value, or zero with no limit.
func (l gatewayLimit) rate() int64 {
	if l.unlimited {
		return 0
	}
	return l.enforced
}

// known returns the project's settings as last read, without reading them.
func (g *GatewayLimits) known(projectID string) domain.GatewayLimitSettings {
	g.mu.Lock()
	defer g.mu.Unlock()
	if project := g.projects[projectID]; project != nil {
		return *project.settings.Load()
	}
	return domain.GatewayLimitSettings{}
}
