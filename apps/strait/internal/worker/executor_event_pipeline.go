package worker

import (
	"context"
	"time"

	"github.com/getsentry/sentry-go"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/telemetry"
)

// Subscribe registers a run lifecycle event subscriber. Must be called before Run().
func (e *Executor) Subscribe(sub RunEventSubscriber) {
	e.subscribers = append(e.subscribers, sub)
}

// emit sends a lifecycle event to all subscribers via the buffered channel.
// Non-blocking: drops the event with a warning if the channel is full or closed.
func (e *Executor) emit(ctx context.Context, event RunLifecycleEvent) {
	if len(e.subscribers) == 0 {
		return
	}

	// Recover from send-on-closed-channel if the executor is shutting down
	// and a pool goroutine emits after eventCh is closed.
	defer func() {
		if r := recover(); r != nil {
			sentry.CurrentHub().Recover(r)
			sentry.Flush(2 * time.Second)
			e.logger.Warn("event channel closed, dropping event",
				"type", event.Type,
				"run_id", event.Run.ID,
			)
			e.recordEventChannelDrop(ctx, eventChannelKindClosed)
		}
	}()

	select {
	case e.eventCh <- runEventEnvelope{ctx: ctx, event: event}:
		e.sampleEventChannelSaturation(ctx, eventChannelKind(event.Type))
	default:
		kind := eventChannelKind(event.Type)
		if e.shouldLogSaturation(kind) {
			e.logger.Warn("event channel full, dropping event",
				"type", event.Type,
				"run_id", event.Run.ID,
			)
		}
		e.recordEventChannelDrop(ctx, kind)
	}
}

// runEventLoop drains the event channel and fans out to all subscribers.
// Exits when eventCh is closed, which happens once the stopped executor's pool is idle.
func (e *Executor) runEventLoop() {
	for env := range e.eventCh {
		for _, sub := range e.subscribers {
			func() {
				defer func() {
					if r := recover(); r != nil {
						e.logger.Error("event subscriber panicked", "panic", r)
					}
				}()
				sub(env.ctx, env.event)
			}()
		}
	}
}

// pipelineCallbackTimeout bounds the step update that follows a terminal job
// run, so a stuck database cannot hold a drain open past its own timeout.
const pipelineCallbackTimeout = 30 * time.Second

// notifyStepEnd is notifyPipelineCallback for a run this process just ended with the given fields. The
// run of a step takes its result and error from them: the next step of the pipeline reads both from
// this run, not from the row. Any other run is passed on as it is.
func (e *Executor) notifyStepEnd(ctx context.Context, run *domain.JobRun, fields map[string]any) {
	if run.PipelineStepRunID != "" {
		run = runForTerminalWebhook(run, run.Status, fields)
	}
	e.notifyPipelineCallback(ctx, run)
}

func (e *Executor) notifyPipelineCallback(ctx context.Context, run *domain.JobRun) {
	if e.pipelineCallback == nil {
		return
	}

	// The job run is already terminal, so the step must follow even when a drain
	// cancels ctx. Without this a SIGTERM leaves the step running with a
	// finished job run until its step_advance timer comes due.
	if !e.handoffs.Add(context.WithoutCancel(ctx), run, e.handOff) {
		e.logger.Error("pipeline callback dropped: after-run queue full; the step_advance timer hands it on",
			"run_id", run.ID, "job_id", run.JobID, "project_id", run.ProjectID)
	}
}

// handOff gives the pipeline engine a batch of finished runs. An engine that
// takes them at once records them together; any other gets them one at a
// time. A panic of the batch hands each run on alone, so that one run does not
// lose the others: a step the batch recorded already is left as it is.
func (e *Executor) handOff(ctx context.Context, runs []*domain.JobRun) {
	if len(runs) > 1 {
		crashpoint.Hit(crashpoint.WorkerBeforeHandoffBatch)
	}
	if batch, ok := e.pipelineCallback.(pipelineBatchCallback); ok && len(runs) > 1 {
		panicked := telemetry.RunRecovered("pipeline handoff batch", func() {
			batchCtx, cancel := context.WithTimeout(ctx, pipelineCallbackTimeout)
			defer cancel()
			if err := batch.OnJobRunsTerminal(batchCtx, runs); err != nil {
				e.logger.Error("pipeline callback failed", "runs", len(runs), "error", err)
			}
		})
		if !panicked {
			return
		}
	}
	for _, run := range runs {
		telemetry.RunRecovered("pipeline callback", func() {
			runCtx, cancel := context.WithTimeout(ctx, pipelineCallbackTimeout)
			defer cancel()
			if err := e.pipelineCallback.OnJobRunTerminal(runCtx, run); err != nil {
				e.logger.Error("pipeline callback failed", "run_id", run.ID, "error", err)
			}
		})
	}
}
