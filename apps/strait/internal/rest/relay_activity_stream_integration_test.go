//go:build integration

package rest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// The whole way of a live update: a row of run_waits, the event its trigger writes, a pass of the relay, Redis, and the
// SSE response a browser reads.
func TestEVT214_AnEventWaitReachesAnSSEClientThroughTheRelay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))
	testRedis, err := testutil.SetupFreshTestRedis(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { testRedis.Cleanup(context.Background()) })
	publisher := pubsub.NewRedisPublisher(testRedis.Client)
	t.Cleanup(func() { _ = publisher.Close() })

	queries := store.New(db.Pool)
	key, err := store.DeriveAuditSigningKey("relay-stream-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)
	mine, other := testutil.ID("relay-stream-project"), testutil.ID("relay-stream-other")
	for _, id := range []string{mine, other} {
		require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-relay-stream", Name: "stream"}))
	}

	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, SSEMaxConns: 10, SSEMaxConnsPerProject: 10},
		Store:  queries,
		PubSub: publisher,
	})
	closeOnCleanup(t, srv)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	relay, err := events.NewRelay(events.Config{
		Store:    events.NewStore(queries),
		Dial:     func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
		Realtime: publisher,
	})
	require.NoError(t, err)
	require.NoError(t, relay.Drain(ctx), "what the projects themselves wrote")

	streamCtx, closeStream := context.WithCancel(ctx)
	request, err := http.NewRequestWithContext(streamCtx, http.MethodGet, ts.URL+"/v2/activity/stream", nil)
	require.NoError(t, err)
	request.Header.Set("X-Internal-Secret", "test-secret-value")
	request.Header.Set("X-Project-Id", mine)
	response, err := ts.Client().Do(request)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	const probe = `{"probe":true}`
	updates, probed := make(chan string, 16), make(chan struct{}, 1)
	reader := tasks.New(t)
	t.Cleanup(func() {
		closeStream()
		_ = response.Body.Close()
		reader.Wait()
	})
	reader.Go(func() {
		lines := bufio.NewScanner(response.Body)
		for lines.Scan() {
			data, ok := strings.CutPrefix(lines.Text(), "data: ")
			switch {
			case !ok:
			case data == probe:
				select {
				case probed <- struct{}{}:
				default:
				}
			default:
				updates <- data
			}
		}
	})
	// The handler subscribes after it sent its headers, so the test asks until it hears itself.
	require.Eventually(t, func() bool {
		if err := publisher.Publish(ctx, domain.RealtimeChannel(mine, domain.RealtimeEventTriggers), []byte(probe)); err != nil {
			return false
		}
		select {
		case <-probed:
			return true
		case <-time.After(50 * time.Millisecond):
			return false
		}
	}, 10*time.Second, 10*time.Millisecond)

	wait := func(project, key string) *domain.EventTrigger {
		trigger := &domain.EventTrigger{
			ID: testutil.ID("relay-stream-" + key), EventKey: key, ProjectID: project,
			SourceType: domain.EventSourceJobRun, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 3600,
			RequestedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour),
		}
		require.NoError(t, queries.CreateEventTrigger(ctx, trigger))
		return trigger
	}
	wait(other, "theirs")
	created := wait(mine, "mine")
	require.Empty(t, updates, "nothing is sent before the relay runs")
	require.NoError(t, relay.Drain(ctx))

	select {
	case data := <-updates:
		var update struct {
			Topic       string `json:"topic"`
			Table       string `json:"table"`
			AggregateID string `json:"aggregate_id"`
			Action      string `json:"action"`
			EventID     string `json:"event_id"`
			Seq         int64  `json:"seq"`
		}
		require.NoError(t, json.Unmarshal([]byte(data), &update))
		assert.Equal(t, "event_trigger.created", update.Topic)
		assert.Equal(t, "waits", update.Table)
		assert.Equal(t, publicid.Encode(domain.IDPrefixRunWait, created.ID), update.AggregateID, "and not the wait of the other project")
		assert.Equal(t, "insert", update.Action)
		assert.True(t, strings.HasPrefix(update.EventID, "evt_"), update.EventID)
		assert.Empty(t, publicidtest.Bare([]byte(data)))
		assert.Positive(t, update.Seq)
	case <-ctx.Done():
		t.Fatal("the client got no update")
	}
}
