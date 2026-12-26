//go:build integration

package events_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid"
	"strait/internal/pubsub"
	"strait/internal/testutil"
)

func TestRealtimeOverRedis(t *testing.T) {
	client := redis.NewClient(eventsRedis.Options())
	t.Cleanup(func() { _ = client.Close() })
	publisher := pubsub.NewRedisPublisher(client)
	t.Cleanup(func() { _ = publisher.Close() })

	subscribe := func(t *testing.T, f outboxFixture, project string) *pubsub.Subscription {
		t.Helper()
		sub, err := publisher.Subscribe(f.ctx, domain.RealtimeChannel(project, domain.RealtimeRuns))
		require.NoError(t, err)
		t.Cleanup(sub.Close)
		return sub
	}
	receive := func(t *testing.T, sub *pubsub.Subscription, wait time.Duration) (relayEnvelope, bool) {
		t.Helper()
		select {
		case data := <-sub.Ch:
			var envelope relayEnvelope
			require.NoError(t, json.Unmarshal(data, &envelope))
			return envelope, true
		case <-time.After(wait):
			return relayEnvelope{}, false
		}
	}
	live := func(c *events.Config) { c.Realtime = publisher }

	t.Run("EVT-203 a dashboard sees a run change within a second", func(t *testing.T) {
		f := newOutboxFixture(t)
		sub := subscribe(t, f, f.project)
		relay, _ := f.relay(t, live)
		f.run(t, relay)
		testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		_, ok := receive(t, sub, time.Minute)
		require.True(t, ok)

		started := time.Now()
		run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		envelope, ok := receive(t, sub, 5*time.Second)

		require.True(t, ok)
		assert.Equal(t, run.ID, publicid.UUID(envelope.Record.RunID))
		assert.Less(t, time.Since(started), time.Second)
	})

	t.Run("EVT-205 a project never sees another project's events", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, otherJob := f.newProject(t, "b")
		f.clearOutbox(t)
		mine := subscribe(t, f, f.project)
		theirs := subscribe(t, f, other)
		relay, _ := f.relay(t, live)

		run := testutil.MustCreateRun(t, f.ctx, f.queries, otherJob, nil)
		require.NoError(t, relay.Drain(f.ctx))

		envelope, ok := receive(t, theirs, 5*time.Second)
		require.True(t, ok)
		assert.Equal(t, run.ID, publicid.UUID(envelope.Record.RunID))
		_, ok = receive(t, mine, 500*time.Millisecond)
		assert.False(t, ok)
	})

	t.Run("EVT-209 a repeated publication carries the same id", func(t *testing.T) {
		f := newOutboxFixture(t)
		sub := subscribe(t, f, f.project)
		relay, _ := f.relay(t, live)
		testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)

		// The mark fails after the live update went out, so the pass rolls back and runs again.
		f.exec(t, `
			CREATE OR REPLACE FUNCTION outbox_test_refuse_mark() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'mark refused'; END $$`)
		f.exec(t, `
			CREATE TRIGGER outbox_test_refuse_mark BEFORE UPDATE ON event_outbox
			FOR EACH STATEMENT EXECUTE FUNCTION outbox_test_refuse_mark()`)
		repair := func() { f.exec(t, `DROP TRIGGER IF EXISTS outbox_test_refuse_mark ON event_outbox`) }
		defer repair()
		require.Error(t, relay.Drain(f.ctx))
		repair()
		require.NoError(t, relay.Drain(f.ctx))

		first, ok := receive(t, sub, 5*time.Second)
		require.True(t, ok)
		second, ok := receive(t, sub, 5*time.Second)
		require.True(t, ok)
		assert.Equal(t, first.ID, second.ID)
	})
}
