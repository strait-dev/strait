package workers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// scriptedDeliveries is a database whose answers a test gives.
type scriptedDeliveries struct {
	*heldSecrets

	claims     [][]store.GatewayTask
	claimErr   error
	claimed    []store.ClaimedTask
	declineErr error
	cancels    []store.GatewayCancel
	finishErr  error

	declined []string
	refused  []string
	finished []string
	lists    int

	// markErrs are the answers to the first tries to mark the workers. steps is the order in which a
	// drain marked them and gave tasks back.
	markErrs []error
	steps    []string
}

var _ deliveryStore = (*scriptedDeliveries)(nil)

func (s *scriptedDeliveries) ClaimGatewayTasks(context.Context, store.SystemScope, string, int) ([]store.GatewayTask, error) {
	if s.claimErr != nil || len(s.claims) == 0 {
		return nil, s.claimErr
	}
	next := s.claims[0]
	s.claims = s.claims[1:]
	return next, nil
}

func (s *scriptedDeliveries) DeclineGatewayTasks(_ context.Context, _ store.SystemScope, _ string, ids []string) ([]string, error) {
	if s.declineErr != nil {
		return nil, s.declineErr
	}
	s.declined = append(s.declined, ids...)
	s.steps = append(s.steps, "decline")
	return []string{"engine"}, nil
}

func (s *scriptedDeliveries) DeclineUnclaimedGatewayTasks(context.Context, store.SystemScope, string) ([]string, error) {
	s.steps = append(s.steps, "give back")
	return []string{"engine"}, nil
}

func (s *scriptedDeliveries) MarkGatewayDraining(context.Context, store.SystemScope, string) error {
	if len(s.markErrs) > 0 {
		err := s.markErrs[0]
		s.markErrs = s.markErrs[1:]
		return err
	}
	s.steps = append(s.steps, "mark")
	return nil
}

func (s *scriptedDeliveries) ListClaimedGatewayTasks(context.Context, store.SystemScope, string) ([]store.ClaimedTask, error) {
	return s.claimed, nil
}

func (s *scriptedDeliveries) ListGatewayCancels(_ context.Context, _ store.SystemScope, _ string, full []store.ActiveWorkerRef, limit int) ([]store.GatewayCancel, error) {
	s.lists++
	var cancels []store.GatewayCancel
	for _, c := range s.cancels {
		if len(cancels) < limit && !slices.Contains(s.finished, c.TaskID) &&
			!slices.Contains(full, store.ActiveWorkerRef{WorkerID: c.WorkerID, ProjectID: c.ProjectID}) {
			cancels = append(cancels, c)
		}
	}
	return cancels, nil
}

func (s *scriptedDeliveries) FinishGatewayCancels(_ context.Context, _ store.SystemScope, _ string, ids []string) error {
	if s.finishErr == nil {
		s.finished = append(s.finished, ids...)
	}
	return s.finishErr
}

func (s *scriptedDeliveries) RecordWorkerAnswer(_ context.Context, answer store.WorkerAnswer) (store.WorkerTaskReceipt, error) {
	s.refused = append(s.refused, answer.TaskID+" "+answer.Status+" "+answer.Error)
	return store.WorkerTaskReceipt{Stored: true, EngineID: "engine"}, nil
}

func newScriptedDelivery(t *testing.T, s *scriptedDeliveries, slots int32, queue int) (*delivery, taskStream, *[]string) {
	t.Helper()
	registry := NewConnectionRegistry()
	stream := connectTasks(t, registry, slots, slots, queue)
	registry.tookOver(stream.ConnectedWorker, nil)
	var notified []string
	return &delivery{
		gatewayID: "g", store: s, registry: registry, signer: assignmentSigner{jwtSigningKey: testTokenSigningKey},
		notify: func(channel string) { notified = append(notified, channel) }, told: map[string]struct{}{},
		givingBack: make(chan struct{}),
	}, stream, &notified
}

func gatewayTask(id string) store.GatewayTask {
	return store.GatewayTask{ID: id, RunID: "run-" + id, WorkerID: "w1", ProjectID: taskProject, Attempt: 1, EngineID: "engine", Call: domain.WorkerCall{
		Deadline: time.Now().Add(time.Minute), TokenExpiresAt: time.Now().Add(time.Minute),
	}}
}

func TestDeliveryFailures(t *testing.T) {
	t.Parallel()

	t.Run("WRK-124 tasks of a claim whose answer was lost go back to their engines", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{claimErr: errors.New("connection reset"), claimed: []store.ClaimedTask{{ID: "a", WorkerID: "w1", ProjectID: taskProject}}}
		d, _, notified := newScriptedDelivery(t, s, 2, 4)
		d.pass(t.Context(), false)
		assert.Empty(t, s.declined, "the claim may still commit")
		s.claimErr = nil
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"a"}, s.declined)
		assert.Equal(t, []string{EngineChannel("engine")}, *notified)
	})

	t.Run("WRK-124 a decline that failed is made again", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{claims: [][]store.GatewayTask{{gatewayTask("a"), gatewayTask("b")}}, declineErr: errors.New("timeout")}
		d, stream, _ := newScriptedDelivery(t, s, 1, 4)
		d.pass(t.Context(), false)
		assert.Equal(t, "a", stream.send(t))
		s.declineErr = nil
		s.claimed = []store.ClaimedTask{{ID: "a", WorkerID: "w1", ProjectID: taskProject}, {ID: "b", WorkerID: "w1", ProjectID: taskProject}}
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"b"}, s.declined)
	})

	t.Run("WRK-124 a healthy gateway does not look for lost claims", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{claimed: []store.ClaimedTask{{ID: "a", WorkerID: "w1", ProjectID: taskProject}}}
		d, _, _ := newScriptedDelivery(t, s, 1, 4)
		d.pass(t.Context(), true)
		assert.Empty(t, s.declined)
	})

	t.Run("WRK-124 an assignment that cannot be signed ends its attempt and is not sent", func(t *testing.T) {
		t.Parallel()
		unsigned := gatewayTask("a")
		unsigned.Call.Signed = true
		s := &scriptedDeliveries{claims: [][]store.GatewayTask{{unsigned, gatewayTask("b")}}}
		d, stream, notified := newScriptedDelivery(t, s, 2, 4)
		d.pass(t.Context(), false)
		assert.Equal(t, []string{"a failed " + unbuildableAssignmentError}, s.refused)
		assert.Equal(t, []string{EngineChannel("engine")}, *notified)
		assert.Equal(t, "b", stream.send(t))
		assert.Empty(t, stream.sent)
		assert.Equal(t, int32(1), freeSlots(d.registry))
	})

	t.Run("WRK-124 a cancel is told once though its row could not be finished", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{cancels: []store.GatewayCancel{{TaskID: "a", RunID: "r", WorkerID: "w1", ProjectID: taskProject}}, finishErr: errors.New("timeout")}
		d, stream, _ := newScriptedDelivery(t, s, 1, 4)
		d.pass(t.Context(), true)
		d.pass(t.Context(), true)
		s.finishErr = nil
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"a"}, s.finished)
		require.Len(t, stream.sent, 1)
		assert.Equal(t, "a", (<-stream.sent).GetCancelTask().GetAssignmentId())
	})

	t.Run("WRK-124 a cancel waits for a worker whose queue is full and is dropped for one that left", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{cancels: []store.GatewayCancel{
			{TaskID: "full", RunID: "r", WorkerID: "w1", ProjectID: taskProject}, {TaskID: "left", RunID: "r", WorkerID: "gone", ProjectID: taskProject},
		}}
		d, stream, _ := newScriptedDelivery(t, s, 1, 1)
		d.registry.workers[workerRegistryKey(taskProject, "w1")].SendCh <- &workerv1.ServerMessage{}
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"left"}, s.finished)
		<-stream.sent
		s.cancels = s.cancels[:1]
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"left", "full"}, s.finished)
	})

	t.Run("WRK-255 the cancels of a worker whose queue is full do not hold up those of others", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{}
		for i := range 3 * deliveryBatch {
			s.cancels = append(s.cancels, store.GatewayCancel{TaskID: fmt.Sprint("full", i), RunID: "r", WorkerID: "w1", ProjectID: taskProject})
		}
		s.cancels = append(s.cancels, store.GatewayCancel{TaskID: "other", RunID: "r", WorkerID: "gone", ProjectID: taskProject})
		d, stream, _ := newScriptedDelivery(t, s, 1, 1)
		d.registry.workers[workerRegistryKey(taskProject, "w1")].SendCh <- &workerv1.ServerMessage{}
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"other"}, s.finished)
		assert.Equal(t, 2, s.lists)
		<-stream.sent
		d.pass(t.Context(), true)
		assert.Equal(t, []string{"other", "full0"}, s.finished, "the one the queue has room for")
	})

	t.Run("WRK-255 a pass that cannot finish its cancels ends", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{finishErr: errors.New("timeout")}
		for i := range 2 * deliveryBatch {
			s.cancels = append(s.cancels, store.GatewayCancel{TaskID: fmt.Sprint("c", i), RunID: "r", WorkerID: "w1", ProjectID: taskProject})
		}
		d, stream, _ := newScriptedDelivery(t, s, 1, 1)
		d.pass(t.Context(), true)
		assert.Equal(t, 1, s.lists)
		assert.Len(t, stream.sent, 1)
	})

	t.Run("WRK-124 a wake that found tasks leaves the cancels to the poll", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{claims: [][]store.GatewayTask{{gatewayTask("a")}}}
		d, _, _ := newScriptedDelivery(t, s, 1, 4)
		d.pass(t.Context(), false)
		assert.Zero(t, s.lists)
		d.pass(t.Context(), false)
		assert.Equal(t, 1, s.lists)
	})
}

func TestLivenessWritesCarriedSlots(t *testing.T) {
	t.Parallel()
	t.Run("WRK-250 a flush writes the slots that earlier calls gave back, once", func(t *testing.T) {
		t.Parallel()
		registry, now := NewConnectionRegistry(), time.Now()
		connectTasks(t, registry, 3, 1, 1)
		st := &recordingLivenessStore{}
		l := newWorkerLiveness(registry, st, nil, time.Minute, time.Hour)
		flush := func() { l.flushRows(t.Context(), registry.Snapshot(), now) }
		assert.Equal(t, 2, workerRow(registry.Snapshot()[0], "g").SlotsCarried, "the registration writes them itself")
		flush()
		require.Empty(t, st.calls())
		registry.answered(taskProject, "w1", "earlier")
		flush()
		flush()
		require.Len(t, st.calls(), 1)
		assert.Equal(t, 1, st.calls()[0][0].SlotsCarried)
	})
}

func TestLivenessClosesMovedWorkers(t *testing.T) {
	t.Parallel()
	t.Run("WRK-117 a flush that finds the worker at another gateway closes its stream here", func(t *testing.T) {
		t.Parallel()
		registry := NewConnectionRegistry()
		stream := connectTasks(t, registry, 1, 1, 1)
		st := &recordingLivenessStore{moved: map[string]bool{"w1": true}}
		l := newWorkerLiveness(registry, st, nil, time.Minute, time.Second)
		l.flushRows(t.Context(), registry.Snapshot(), time.Now().Add(time.Hour))
		select {
		case <-stream.abortCh:
		default:
			require.Fail(t, "the stream stayed open")
		}
		require.ErrorIs(t, stream.abortErr, errStreamReplaced)
		assert.Empty(t, st.registered, "the row of the other gateway is not overwritten")
	})
}

// A worker that connects again reads which of its calls are open and then takes them over. A cancel that
// the gateway passes on between the two would find no call to end, or have it taken over after its end.
func TestCancelDuringTakeOver(t *testing.T) {
	t.Parallel()
	for name, connect := range map[string]func(*testing.T, *ConnectionRegistry) taskStream{
		"a call of an earlier stream": func(t *testing.T, r *ConnectionRegistry) taskStream {
			t.Helper()
			return reconnectNaming(t, r, 1, 0, "c")
		},
		"a call the new stream was handed": func(t *testing.T, r *ConnectionRegistry) taskStream {
			t.Helper()
			next := reconnectNaming(t, r, 1, 1)
			require.NoError(t, deliverTask(r, "c"))
			return next
		},
	} {
		t.Run("WRK-264 a cancel during the take-over gives the slot back of "+name, func(t *testing.T) {
			t.Parallel()
			s := &scriptedDeliveries{cancels: []store.GatewayCancel{{TaskID: "c", RunID: "run-c", WorkerID: "w1", ProjectID: taskProject}}}
			d, _, _ := newScriptedDelivery(t, s, 1, 4)
			next := connect(t, d.registry)

			d.claiming.RLock() // As settleEarlierTasks does. Its statement says that c is open.
			passed := make(chan struct{})
			pass := tasks.New(t)
			pass.Go(func() {
				defer close(passed)
				d.passOnCancels(t.Context())
			})
			require.Eventually(t, func() bool {
				select {
				case <-passed:
					return true
				default:
				}
				if d.claiming.TryRLock() {
					d.claiming.RUnlock()
					return false
				}
				return true
			}, 5*time.Second, time.Millisecond, "the pass is over or waits")
			d.registry.tookOver(next.ConnectedWorker, []string{"c"})
			d.claiming.RUnlock()
			pass.Wait()

			assert.Equal(t, []string{"c"}, s.finished)
			assert.Equal(t, int32(1), freeSlots(d.registry))
			assert.Empty(t, d.registry.tasksOf(next.ConnectedWorker))
		})
	}
}
