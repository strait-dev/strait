package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/testutil/tasks"
)

// serviceOf is a component of one service.
func serviceOf(name string, service func(context.Context) error) component {
	return component{name: name, start: func(p *process) error {
		p.group.Go(name, service)
		return nil
	}}
}

// WRK-219: a process that fails says everything that failed, also what failed during its stop.
func TestWRK219_EveryFailureIsReturned(t *testing.T) {
	t.Parallel()

	t.Run("WRK-219 two services fail and both errors are returned", func(t *testing.T) {
		t.Parallel()
		taken, lost := errors.New("port taken"), errors.New("the last write failed")
		p := &process{cfg: &config.Config{}}
		err := p.serve(t.Context(), []component{
			serviceOf("writer", func(ctx context.Context) error {
				<-ctx.Done()
				return lost
			}),
			serviceOf("listener", func(context.Context) error { return taken }),
		})
		require.ErrorIs(t, err, taken)
		require.ErrorIs(t, err, lost)
		require.ErrorContains(t, err, "services: ")
		require.ErrorContains(t, err, "writer: ")
		require.ErrorContains(t, err, "listener: ")
	})

	t.Run("WRK-219 two services with the same error are two failures", func(t *testing.T) {
		t.Parallel()
		drains := func(ctx context.Context) error {
			<-ctx.Done()
			return context.DeadlineExceeded
		}
		ctx, signal := context.WithCancel(t.Context())
		signal()
		p := &process{cfg: &config.Config{}}
		err := p.serve(ctx, []component{serviceOf("runs", drains), serviceOf("deliveries", drains)})
		require.ErrorContains(t, err, "runs: context deadline exceeded")
		require.ErrorContains(t, err, "deliveries: context deadline exceeded")
	})

	t.Run("WRK-219 a failed start also returns what failed in the stop after it", func(t *testing.T) {
		t.Parallel()
		lost, refused := errors.New("the last write failed"), errors.New("port taken")
		p := &process{cfg: &config.Config{}}
		err := p.serve(t.Context(), []component{
			serviceOf("writer", func(ctx context.Context) error {
				<-ctx.Done()
				return lost
			}),
			{name: "listener", start: func(*process) error { return refused }},
		})
		require.ErrorIs(t, err, refused)
		require.ErrorIs(t, err, lost)
		require.ErrorContains(t, err, "start listener: port taken")
	})
}

// WRK-219: a panic in a service ends the process as a failure does: the others drain first.
func TestWRK219_PanicDrainsWhatRuns(t *testing.T) {
	t.Parallel()
	panics := func() { panic("bad state") }
	tests := []struct {
		name   string
		broken component
	}{
		{name: "in a service", broken: serviceOf("broken", func(context.Context) error {
			panics()
			return nil
		})},
		{name: "in a start", broken: component{name: "broken", start: func(*process) error {
			panics()
			return nil
		}}},
	}
	for _, tt := range tests {
		t.Run("WRK-219 "+tt.name, func(t *testing.T) {
			t.Parallel()
			var events []string
			p := &process{cfg: &config.Config{}}
			p.onStop(func() { events = append(events, "stopped") })
			err := p.serve(t.Context(), []component{
				serviceOf("run in flight", func(ctx context.Context) error {
					<-ctx.Done()
					events = append(events, "drained")
					return nil
				}),
				tt.broken,
			})
			panicked, ok := errors.AsType[*tick.PanicError](err)
			require.True(t, ok, "got %v", err)
			assert.Equal(t, "bad state", panicked.Value)
			assert.Equal(t, []string{"drained", "stopped"}, events)
		})
	}
}

// WRK-219: a listener and the wait that shuts it down are two services. Whenever the process is told
// to stop, or another part fails, both start. One without the other would hang the stop.
func TestWRK219_BothHalvesOfAServiceStart(t *testing.T) {
	t.Parallel()
	failed := errors.New("failed")
	for _, tt := range []struct {
		name string
		last func(stop context.CancelFunc) component
	}{
		{name: "the signal came before the start", last: func(context.CancelFunc) component {
			return serviceOf("idle", func(context.Context) error { return nil })
		}},
		{name: "the signal comes during the start", last: func(stop context.CancelFunc) component {
			return component{name: "signal", start: func(*process) error {
				stop()
				return nil
			}}
		}},
		{name: "another service fails", last: func(context.CancelFunc) component {
			return serviceOf("fails", func(context.Context) error { return failed })
		}},
		{name: "another component cannot start", last: func(context.CancelFunc) component {
			return component{name: "fails", start: func(*process) error { return failed }}
		}},
	} {
		t.Run("WRK-219 "+tt.name, func(t *testing.T) {
			t.Parallel()
			for range 200 {
				ctx, stop := context.WithCancel(t.Context())
				if tt.name == "the signal came before the start" {
					stop()
				}
				closed := make(chan struct{})
				pair := component{name: "listener", start: func(p *process) error {
					p.group.Go("serve", func(context.Context) error {
						<-closed
						return nil
					})
					p.group.Go("shutdown", func(ctx context.Context) error {
						<-ctx.Done()
						close(closed)
						return nil
					})
					return nil
				}}
				p := &process{cfg: &config.Config{}}
				done := make(chan error, 1)
				serving := tasks.New(t)
				serving.Go(func() { done <- p.serve(ctx, []component{pair, tt.last(stop)}) })
				select {
				case err := <-done:
					if err != nil {
						require.ErrorIs(t, err, failed)
					}
				case <-time.After(10 * time.Second):
					require.FailNow(t, "the process hangs in its stop")
				}
				serving.Wait()
				stop()
			}
		})
	}
}

// WRK-219: what outlives the services ends at its stop and not at the signal, and one loop that
// panics takes no other one with it.
func TestWRK219_LoopsOutliveTheServices(t *testing.T) {
	t.Parallel()
	signal, stop := context.WithCancel(t.Context())
	loops := newLoopGroup(signal)
	broken, healthy, ended := make(chan struct{}), make(chan context.Context, 1), make(chan struct{})
	loops.Go("broken", func(context.Context) {
		defer close(broken)
		panic("bad state")
	})
	loops.Go("healthy", func(ctx context.Context) {
		healthy <- ctx
		<-ctx.Done()
		close(ended)
	})
	<-broken
	stop()
	running := <-healthy
	require.NoError(t, running.Err(), "neither the panic nor the signal ends it")

	loops.stop()
	loops.stop()
	select {
	case <-ended:
	default:
		t.Error("stop returned before the loop had ended")
	}
}
