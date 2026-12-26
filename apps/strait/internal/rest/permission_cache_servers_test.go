package rest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/pubsub"
)

// permissionServers are API servers that share one Redis and one cache bus.
type permissionServers struct {
	redis   *miniredis.Miniredis
	servers []*permissionServer

	mu sync.Mutex
	// held keeps messages back while hold is set.
	hold bool
	held [][]byte
}

var _ pubsub.Publisher = (*permissionServers)(nil)

// permissionServer is one server, with the traffic it sends to Redis.
type permissionServer struct {
	*permissionCache

	registry *straitcache.Registry
	commands atomic.Int64
	// refuseWrites is how many of the next writes Redis refuses.
	refuseWrites atomic.Int64
}

func newPermissionServers(t *testing.T, count int) *permissionServers {
	t.Helper()
	group := &permissionServers{redis: miniredis.RunT(t)}
	for range count {
		server := &permissionServer{registry: straitcache.NewRegistry(straitcache.RegistryConfig{})}
		client := redis.NewClient(&redis.Options{Addr: group.redis.Addr(), MaxRetries: -1, DisableIdentity: true})
		client.AddHook(server)
		t.Cleanup(func() { _ = client.Close() })
		server.permissionCache = newPermissionCache(time.Minute, apiCacheDeps{
			Redis:    client,
			Registry: server.registry,
			Bus:      straitcache.NewBus(group, straitcache.BusConfig{Origin: server.registry.Origin()}),
		})
		t.Cleanup(server.Stop)
		group.servers = append(group.servers, server)
	}
	return group
}

// Publish hands the message to every server before it returns.
func (g *permissionServers) Publish(ctx context.Context, _ string, data []byte) error {
	g.mu.Lock()
	if g.hold {
		g.held = append(g.held, data)
		g.mu.Unlock()
		return nil
	}
	g.mu.Unlock()
	for _, server := range g.servers {
		server.registry.Handle(ctx, data)
	}
	return nil
}

func (g *permissionServers) PublishBatch(ctx context.Context, messages []pubsub.PubSubMessage) error {
	for _, message := range messages {
		if err := g.Publish(ctx, message.Channel, message.Data); err != nil {
			return err
		}
	}
	return nil
}

func (g *permissionServers) Subscribe(context.Context, string) (*pubsub.Subscription, error) {
	return nil, errors.New("the servers are handed their messages")
}

func (g *permissionServers) Close() error { return nil }

func (g *permissionServers) holdMessages() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hold = true
}

func (g *permissionServers) deliverHeld(ctx context.Context) {
	g.mu.Lock()
	held := g.held
	g.hold, g.held = false, nil
	g.mu.Unlock()
	for _, data := range held {
		_ = g.Publish(ctx, "", data)
	}
}

func (s *permissionServer) DialHook(next redis.DialHook) redis.DialHook { return next }

func (s *permissionServer) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if err := s.sends(cmd); err != nil {
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

func (s *permissionServer) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if err := s.sends(cmds...); err != nil {
			for _, cmd := range cmds {
				cmd.SetErr(err)
			}
			return err
		}
		return next(ctx, cmds)
	}
}

func (s *permissionServer) sends(cmds ...redis.Cmder) error {
	s.commands.Add(1)
	writes := slices.ContainsFunc(cmds, func(cmd redis.Cmder) bool {
		return !slices.Contains([]string{"get", "smembers", "scan", "exists"}, cmd.Name())
	})
	if writes && s.refuseWrites.Load() > 0 {
		s.refuseWrites.Add(-1)
		return errors.New("redis refuses the write")
	}
	return nil
}

// permissionChanges are the two ways a server removes cached permissions.
var permissionChanges = map[string]func(ctx context.Context, changed *permissionServer){
	"one user": func(ctx context.Context, changed *permissionServer) {
		changed.InvalidateWithVersionContext(ctx, "proj", "user", time.Now().UnixNano())
	},
	"a project": func(ctx context.Context, changed *permissionServer) {
		changed.InvalidateProject(ctx, "proj", time.Now().UnixNano())
	},
}

// rowVersion is the version of permissions read from the database. It is far
// below that of a change, which is a time.
const rowVersion = 7

func assertPermissionGone(t *testing.T, servers *permissionServers) {
	t.Helper()
	for i, server := range servers.servers {
		perms, ok := server.GetContext(t.Context(), "proj", "user")
		assert.False(t, ok, "server %d still serves %v", i, perms)
	}
}

func TestPermissionCache_ChangeIsClearedByItsServer(t *testing.T) {
	t.Parallel()
	for name, change := range permissionChanges {
		t.Run("ACC-198 the change of "+name+" ends on every server and the others send Redis nothing", func(t *testing.T) {
			t.Parallel()
			servers := newPermissionServers(t, 2)
			changed, peer := servers.servers[0], servers.servers[1]
			changed.SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
			_, ok := peer.Get("proj", "user")
			require.True(t, ok, "the peer serves the entry before the change")
			sent := peer.commands.Load()

			change(t.Context(), changed)

			assert.Zero(t, peer.commands.Load()-sent, "commands the peer sent for a change that is cleared already")
			assertPermissionGone(t, servers)
		})
	}
}

func TestPermissionCache_FailedClearIsTriedAgain(t *testing.T) {
	t.Parallel()
	for name, change := range permissionChanges {
		t.Run("ACC-199 the change of "+name+" is cleared by its own server when the first tries fail", func(t *testing.T) {
			t.Parallel()
			servers := newPermissionServers(t, 2)
			changed := servers.servers[0]
			changed.SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
			// No other server hears of the change, so none can clear for it.
			servers.holdMessages()
			changed.refuseWrites.Store(2)

			change(t.Context(), changed)

			assertPermissionGone(t, servers)
		})

		t.Run("ACC-199 the change of "+name+" is cleared by another server when its own cannot", func(t *testing.T) {
			t.Parallel()
			servers := newPermissionServers(t, 2)
			changed := servers.servers[0]
			changed.SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
			changed.refuseWrites.Store(1000)

			change(t.Context(), changed)

			changed.refuseWrites.Store(0)
			assertPermissionGone(t, servers)
		})
	}

	t.Run("ACC-199 a message whose sender did not clear makes every server clear", func(t *testing.T) {
		t.Parallel()
		servers := newPermissionServers(t, 2)
		servers.servers[0].SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
		publishTestInvalidate(t, servers.servers[1].registry, permissionProjectCacheNamespace, "proj")

		assertPermissionGone(t, servers)
	})
}

func TestPermissionCache_OldPermissionsStoredAfterTheClear(t *testing.T) {
	t.Parallel()
	for name, change := range permissionChanges {
		t.Run("ACC-200 a server that read before the change of "+name+" cannot bring the permission back", func(t *testing.T) {
			t.Parallel()
			servers := newPermissionServers(t, 2)
			changed, late := servers.servers[0], servers.servers[1]

			change(t.Context(), changed)
			late.SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)

			assertPermissionGone(t, servers)
		})

		t.Run("ACC-200 an update on its way during the change of "+name+" cannot bring the permission back", func(t *testing.T) {
			t.Parallel()
			servers := newPermissionServers(t, 3)
			changed, reader := servers.servers[0], servers.servers[1]
			servers.holdMessages()
			reader.SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)

			change(t.Context(), changed)
			servers.deliverHeld(t.Context())

			assertPermissionGone(t, servers)
		})
	}
}

// A server can die between the commit of a role change and its clearing. The
// change's event then makes the outbox relay clear the project.
func TestPermissionCache_RelayRepairsARoleChange_ACC205(t *testing.T) {
	t.Parallel()
	servers := newPermissionServers(t, 3)
	servers.servers[0].SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
	relay := straitcache.NewProjectEntries(redis.NewClient(&redis.Options{Addr: servers.redis.Addr()}), permissionCacheNamespace, time.Minute)
	sent := make([]int64, len(servers.servers))
	for i, server := range servers.servers {
		sent[i] = server.commands.Load()
	}

	require.NoError(t, relay.ClearProject(t.Context(), "proj"))
	publishTestInvalidate(t, servers.servers[1].registry, permissionProjectClearedNamespace, "proj")

	for i, server := range servers.servers {
		assert.Zero(t, server.commands.Load()-sent[i], "commands server %d sent", i)
	}
	assertPermissionGone(t, servers)

	// A server that read the old permissions before the change stores them now.
	servers.servers[2].SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
	assertPermissionGone(t, servers)
}

// The barrier of a removed member refuses that member's old permissions on its
// own. Clearing the project for a role must leave it in place.
func TestPermissionCache_ClearingAProjectKeepsBarriers_ACC206(t *testing.T) {
	t.Parallel()
	for name, indexed := range map[string]bool{"from the index": true, "by looking through Redis": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			servers := newPermissionServers(t, 2)
			changed, peer := servers.servers[0], servers.servers[1]
			peer.SetWithVersion("proj", "other", []string{domain.PermissionJobsWrite}, rowVersion)
			if indexed {
				peer.SetWithVersion("proj", "user", []string{domain.PermissionJobsWrite}, rowVersion)
			} else {
				servers.redis.Del("strait:cache:index:permission:proj")
			}
			changed.InvalidateWithVersionContext(t.Context(), "proj", "user", time.Now().UnixNano())

			changed.InvalidateProject(t.Context(), "proj", time.Now().UnixNano())

			kept, err := servers.redis.Get("strait:cache:permission:proj\x00user")
			require.NoError(t, err, "the removed member's barrier is still there")
			assert.Contains(t, kept, `"barrier":true`)
			_, ok := peer.GetContext(t.Context(), "proj", "other")
			assert.False(t, ok, "the other member's entry is gone")
		})
	}
}
