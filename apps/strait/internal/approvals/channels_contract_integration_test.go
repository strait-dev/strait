//go:build integration

package approvals_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/store"
)

// fakeChannel decides, and remembers what it was told.
type fakeChannel struct{ events *[]string }

func (fakeChannel) Name() string { return "fake" }

func (fakeChannel) Decides() bool { return true }

func (f fakeChannel) Notify(_ context.Context, _ *store.Queries, _ store.ProjectScope, notices []approvals.Notice) error {
	for _, n := range notices {
		*f.events = append(*f.events, n.Event)
	}
	return nil
}

// Every channel that decides gives the same rows, whichever it is.
func TestChannelContract(t *testing.T) {
	var told []string
	for name, channel := range map[string]approvals.Channel{
		"APPR-060 APPR-073 the dashboard": approvals.Dashboard{},
		"APPR-073 the fake":               fakeChannel{events: &told},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			var err error
			w.s, err = newService(w.q, w.runs, channel, approvals.Notifications{})
			require.NoError(t, err)
			w.route(t, nil)
			yes, no := w.action(t), w.action(t)

			waiting, err := w.inbox(t, "ana", 0, "")
			require.NoError(t, err)
			require.Len(t, waiting, 2)
			assert.Equal(t, []string{no.ID, yes.ID}, []string{waiting[0].ID, waiting[1].ID}, "newest first")
			assert.Equal(t, "Send $12,400 to Acme", waiting[0].Summary)

			for _, answer := range []approvals.Answer{approve(yes), reject(no)} {
				answer.Channel = channel.Name()
				got, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), answer)
				require.NoError(t, err)
				assert.Equal(t, channel.Name(), got.Decision.Channel)
			}
			assert.Equal(t, approvals.StateApproved, settled(t, yes))
			assert.Equal(t, approvals.StateRejected, settled(t, no))
			edit := approve(yes)
			edit.Channel, edit.Verdict = channel.Name(), approvals.VerdictEditThenApprove
			_, err = w.s.Decide(t.Context(), w.scope, w.user("bo"), edit)
			require.ErrorIs(t, err, approvals.ErrAlreadyDecided)
			waiting, err = w.inbox(t, "ana", 0, "")
			require.NoError(t, err)
			assert.Empty(t, waiting)
		})
	}
	assert.Equal(t, []string{"approval.requested", "approval.requested", "approval.completed", "approval.completed"}, told)
}

func TestInbox(t *testing.T) {
	t.Run("APPR-060 pages hold what the person may answer, newest first", func(t *testing.T) {
		w := newWorld(t)
		w.route(t, nil)
		var want []string
		for range 5 {
			want = append([]string{w.action(t).ID}, want...)
			w.step(t, func(r *approvals.StepRequest) { r.Approvers = []string{"bo"} })
		}
		var got []string
		before := ""
		for {
			page, err := w.inbox(t, "ana", 2, before)
			require.NoError(t, err)
			if len(page) == 0 {
				break
			}
			for _, a := range page {
				got = append(got, a.ID)
			}
			before = page[len(page)-1].ID
		}
		assert.Equal(t, want, got)
	})
}

func TestNotifications(t *testing.T) {
	deliveries := func(t *testing.T, a *approvals.Approval) []string {
		t.Helper()
		return list(t, `SELECT channel_id::text FROM notification_deliveries WHERE payload->>'approval_id' = $1 ORDER BY channel_id`, a.ID)
	}

	t.Run("APPR-010 each channel of the route gets one delivery", func(t *testing.T) {
		w := newWorld(t)
		one, two := w.channel(t, ""), w.channel(t, "")
		w.channel(t, "")
		w.route(t, func(r *approvals.Route) { r.ChannelIDs = []string{two, one, newWorld(t).channel(t, "")} })
		a := w.action(t)
		assert.Equal(t, []string{one, two}, deliveries(t, a))
		assert.Equal(t, []string{"pending t"}, list(t, `
			SELECT DISTINCT concat_ws(' ', payload->>'status', payload->'state' IS NULL)
			FROM notification_deliveries WHERE payload->>'approval_id' = $1`, a.ID), "a notice says where the approval is as its status")
		waiting, err := w.inbox(t, "ana", 0, "")
		require.NoError(t, err)
		assert.Len(t, waiting, 1)
	})

	t.Run("EVT-321 APPR-010 a step tells every channel of its environment", func(t *testing.T) {
		w := newWorld(t)
		env := w.environment(t)
		all, mine, off := w.channel(t, ""), w.channel(t, env), w.channel(t, "")
		w.channel(t, w.environment(t))
		execSQL(t, `UPDATE notification_channels SET enabled = false WHERE id = $1`, off)
		a := w.step(t, func(r *approvals.StepRequest) { r.EnvironmentID = env })
		assert.Equal(t, []string{all, mine}, deliveries(t, a))
	})

	t.Run("EVT-321 APPR-011 one channel fails and the other delivers", func(t *testing.T) {
		w := newWorld(t)
		bad, good := w.channel(t, ""), w.channel(t, "")
		w.route(t, func(r *approvals.Route) { r.ChannelIDs = []string{bad, good} })
		a := w.action(t)

		ctx := store.PlatformContext(t.Context(), store.PlatformDelivery)
		claimed, err := w.q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 1000}, time.Minute)
		require.NoError(t, err)
		handled := 0
		for i := range claimed {
			d := &claimed[i]
			switch d.ChannelID {
			case bad:
				d.Status, d.Attempts, d.LastError, d.NextRetryAt = "pending", 1, "500 from Slack", new(time.Now().Add(time.Minute))
			case good:
				d.Status, d.Attempts, d.DeliveredAt = "delivered", 1, new(time.Now())
			default:
				continue
			}
			ok, err := w.q.UpdateClaimedNotificationDelivery(ctx, d)
			require.NoError(t, err)
			assert.True(t, ok)
			handled++
		}
		assert.Equal(t, 2, handled, "a channel has a delivery of its own")
		assert.Equal(t, approvals.StatePending, state(t, a))
		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.NoError(t, err)
	})

	t.Run("APPR-013 a route with no channels is in the inbox only", func(t *testing.T) {
		w := newWorld(t)
		w.channel(t, "")
		w.route(t, nil)
		a := w.action(t)
		assert.Empty(t, deliveries(t, a))
		waiting, err := w.inbox(t, "ana", 0, "")
		require.NoError(t, err)
		assert.Len(t, waiting, 1)
	})
}
