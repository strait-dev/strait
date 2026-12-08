package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/queue"
	storepkg "strait/internal/store"

	"go.opentelemetry.io/otel"
)

// eventResumeChunk is how many event waits one transition resumes. A chunk is the unit that
// commits or rolls back together, so it bounds both the statements of a send and what a refused
// admission leaves waiting.
const eventResumeChunk = 500

// ErrEventBatchUnsupported reports a store that cannot receive many event waits at once. The caller
// resumes the waits one at a time.
var ErrEventBatchUnsupported = errors.New("store cannot receive event waits in a batch")

// eventStepReceiver is a store that receives the event waits of many workflow steps in a fixed
// number of statements.
type eventStepReceiver interface {
	ReceiveEventsAndCompleteSteps(
		ctx context.Context,
		scope storepkg.TenantScope,
		waits []storepkg.EventStepWait,
		payload json.RawMessage,
		receivedAt time.Time,
		sentBy string,
	) ([]storepkg.EventStepWait, error)
}

// ReceiveEvents delivers payload to the event waits of workflow steps and moves their workflow runs
// on, in transitions of at most eventResumeChunk waits. A transition marks its waits received,
// completes their steps, counts the steps toward their dependents and creates the job runs that
// became ready, in a number of statements that does not grow with the waits. It commits whole or
// not at all, so a wait is never received without its workflow having moved, and a refused
// admission or a crash leaves the waits of that transition waiting.
//
// The runs a transition creates are admitted together, so a bucket that holds fewer tokens than the
// transition needs refuses all of them. The transition then runs again on half the waits, down to
// one, so a send admits as many runs as the bucket holds and no more, in a number of attempts that
// grows with the logarithm of the chunk and not with the waits.
//
// It returns the waits it received. On an error it returns the waits of the transitions that
// committed before it, and stops: the waits after it are still waiting. A wait that has closed, or
// whose step or workflow run has finished, is skipped without an error.
func (s *StepCallback) ReceiveEvents(
	ctx context.Context,
	scope storepkg.TenantScope,
	waits []storepkg.EventStepWait,
	payload json.RawMessage,
	receivedAt time.Time,
	sentBy string,
) ([]storepkg.EventStepWait, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.ReceiveEvents")
	defer span.End()

	if _, ok := s.store.(eventStepReceiver); !ok {
		return nil, ErrEventBatchUnsupported
	}
	received := make([]storepkg.EventStepWait, 0, len(waits))
	size := eventResumeChunk
	for start := 0; start < len(waits); {
		chunk := waits[start:min(start+size, len(waits))]
		var done []storepkg.EventStepWait
		err := s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
			var err error
			done, err = s.receiveEventChunk(ctx, scope, chunk, payload, receivedAt, sentBy)
			return err
		})
		if errors.Is(err, queue.ErrEnqueueThrottled) && len(chunk) > 1 {
			size = len(chunk) / 2
			continue
		}
		if err != nil {
			return received, fmt.Errorf("resume event waits: %w", err)
		}
		received = append(received, done...)
		start += len(chunk)
	}
	return received, nil
}

// receiveEventChunk is one transition of ReceiveEvents.
func (s *StepCallback) receiveEventChunk(
	ctx context.Context,
	scope storepkg.TenantScope,
	chunk []storepkg.EventStepWait,
	payload json.RawMessage,
	receivedAt time.Time,
	sentBy string,
) ([]storepkg.EventStepWait, error) {
	receiver, ok := s.store.(eventStepReceiver)
	if !ok {
		return nil, ErrEventBatchUnsupported
	}
	done, err := receiver.ReceiveEventsAndCompleteSteps(ctx, scope, chunk, payload, receivedAt, sentBy)
	if err != nil {
		return nil, fmt.Errorf("receive event waits: %w", err)
	}
	if len(done) == 0 {
		return nil, nil
	}
	crashpoint.Hit(crashpoint.WorkflowAfterEventsReceived)
	stepRunIDs := make([]string, len(done))
	for i, wait := range done {
		stepRunIDs[i] = wait.StepRunID
	}
	if err := s.advanceWrittenSteps(ctx, stepRunIDs, true); err != nil {
		return nil, err
	}
	return done, nil
}
