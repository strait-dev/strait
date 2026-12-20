//go:build integration

package events_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

var errRelayDied = errors.New("the relay died")

// dyingStore ends the first pass that appends to the Record, before its commit or after it with the answer lost.
type dyingStore struct {
	events.Store

	afterCommit bool
	died        *bool
	appended    *bool
}

func (s dyingStore) InTx(ctx context.Context, fn func(tx events.Store) error) error {
	err := s.Store.InTx(ctx, func(tx events.Store) error {
		if err := fn(dyingTx{Store: tx, appended: s.appended}); err != nil {
			return err
		}
		if *s.appended && !*s.died && !s.afterCommit {
			*s.died = true
			return errRelayDied
		}
		return nil
	})
	if err == nil && *s.appended && !*s.died {
		*s.died = true
		return errRelayDied
	}
	return err
}

type dyingTx struct {
	events.Store

	appended *bool
}

func (s dyingTx) InTx(ctx context.Context, fn func(tx events.Store) error) error {
	return s.Store.InTx(ctx, func(tx events.Store) error { return fn(dyingTx{Store: tx, appended: s.appended}) })
}

func (s dyingTx) AppendAuditEventsUnannounced(ctx context.Context, entries ...*domain.AuditEvent) error {
	*s.appended = true
	return s.Store.AppendAuditEventsUnannounced(ctx, entries...)
}

// REC-001: a trigger that committed leaves one entry with the person who asked, although the relay dies before or
// after the commit of the pass that writes it, and another relay takes over. The chain still verifies.
func TestAsked_REC001_ADeadRelayLeavesOneEntryPerTrigger(t *testing.T) {
	for name, afterCommit := range map[string]bool{"before its commit": false, "after its commit, answer lost": true} {
		t.Run(name, func(t *testing.T) {
			f := newOutboxFixture(t)
			run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
			pipeline := testutil.MustCreatePipeline(t, f.ctx, f.queries, &testutil.PipelineOpts{ProjectID: &f.project})
			pipelineRun := testutil.MustCreatePipelineRun(t, f.ctx, f.queries, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &f.project})
			f.ask(t, run.ID, domain.AuditActionJobTriggered)
			f.ask(t, pipelineRun.ID, domain.AuditActionPipelineTriggered)
			waiting := events.Asked{Action: domain.AuditActionJobTriggered, ActorID: "key-8", ActorType: "api_key", Details: map[string]any{"debounced": true}}
			asked, err := waiting.Encode()
			require.NoError(t, err)
			f.publish(t, events.Event{
				ProjectID: f.project, Topic: store.TopicTriggerBuffered, AggregateType: "job", AggregateID: f.job.ID,
				Payload: map[string]any{"job_id": f.job.ID, "asked": asked},
			})

			var died, appended bool
			relay, _ := f.relay(t, func(c *events.Config) {
				c.Store = dyingStore{Store: events.NewStore(f.queries), afterCommit: afterCommit, died: &died, appended: &appended}
			})
			_ = relay.Drain(f.ctx)
			require.True(t, died)
			next, _ := f.relay(t)
			require.NoError(t, next.Drain(f.ctx))
			require.NoError(t, next.Drain(f.ctx))

			for _, want := range []struct{ run, action, kind, target string }{
				{run.ID, domain.AuditActionJobTriggered, "job", f.job.ID},
				{pipelineRun.ID, domain.AuditActionPipelineTriggered, "pipeline", pipeline.ID},
			} {
				var entries int
				var action, kind, target, actor, ip, agent, request string
				require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `
					SELECT count(*) OVER (), action, subject_type, subject_id, actor_id, remote_ip, user_agent, request_id
					FROM record_entries WHERE data->>'run_id' = $1 AND data->>'change' = 'created'`, want.run,
				).Scan(&entries, &action, &kind, &target, &actor, &ip, &agent, &request))
				assert.Equal(t, 1, entries)
				assert.Equal(t, []string{want.action, want.kind, want.target, "key-7", "203.0.113.9", "cli/2", "req-1"},
					[]string{action, kind, target, actor, ip, agent, request})
			}
			assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM record_entries WHERE data->>'change' = 'buffered'
				AND action = $1 AND subject_id = $2 AND actor_id = 'key-8'`, domain.AuditActionJobTriggered, f.job.ID))
			checked, err := f.queries.VerifyAuditChain(f.ctx, f.project)
			require.NoError(t, err)
			assert.True(t, checked.Valid)
		})
	}
}

// ask puts who asked on the created event of a run, as the statement that creates the run does.
func (f outboxFixture) ask(t *testing.T, runID, action string) {
	t.Helper()
	asked := events.Asked{
		Action: action, ActorID: "key-7", ActorType: "api_key", RemoteIP: "203.0.113.9", UserAgent: "cli/2",
		RequestID: "req-1", AuthKind: "api_key",
	}
	encoded, err := asked.Encode()
	require.NoError(t, err)
	f.exec(t, `UPDATE event_outbox SET payload = payload || jsonb_build_object('asked', $2::jsonb)
		WHERE aggregate_id = $1 AND topic LIKE '%.created'`, runID, encoded)
}
