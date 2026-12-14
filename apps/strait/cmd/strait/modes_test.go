package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/scheduler"
	"strait/internal/testutil/tasks"
)

func namesOf(running []component) []string {
	return lo.Map(running, func(c component, _ int) string { return c.name })
}

// WRK-217: what each mode runs. A change here is a change of what a deployment
// needs, so it is spelled out instead of derived from the table.
func TestWRK217_ModeMatrix(t *testing.T) {
	t.Parallel()
	everywhere := []string{
		"pool tuners", "cache bus", "backpressure refills", "usage leases", "job dependents listener",
		"database pool samplers", "profiling listener",
	}
	engineWork := []string{
		"analytics export", "queue ticker", "usage reconcile", "webhook delivery", "notification delivery",
		"budget release", "run cost sweep", "log drain delivery", "database watchdog", "queue health sampler",
		"outbox relay", "executor", "scheduler",
	}
	want := map[string][]string{
		config.ModeAPI:     append([]string{"analytics export", "http api"}, everywhere...),
		config.ModeEngine:  append(append([]string{"ops listener"}, engineWork...), everywhere...),
		config.ModeGateway: append([]string{"ops listener", "grpc server", "task delivery"}, everywhere...),
		config.ModeAll:     append(append([]string{"http api", "grpc server"}, engineWork...), everywhere...),
	}
	for _, mode := range config.Modes() {
		assert.ElementsMatch(t, want[mode], namesOf(componentsOf(mode)), "mode %s", mode)
	}
	assert.Empty(t, componentsOf("worker"))
}

// WRK-217: all is the union of the split modes, so no work is lost or added by
// splitting a deployment.
func TestWRK217_AllIsTheUnion(t *testing.T) {
	t.Parallel()
	all := namesOf(componentsOf(config.ModeAll))
	split := []string{config.ModeAPI, config.ModeEngine, config.ModeGateway}

	names := namesOf(components)
	assert.Len(t, lo.Uniq(names), len(names), "a component is listed once")
	for _, c := range components {
		assert.NotEmpty(t, lo.Intersect(c.modes, split), "%s runs in no split mode", c.name)
		assert.Subset(t, config.Modes(), c.modes, "%s", c.name)
		assert.NotNil(t, c.start, "%s", c.name)
		if lo.Contains(c.modes, config.ModeAll) {
			assert.Empty(t, c.inAll, "%s runs in all and needs no stand-in", c.name)
			continue
		}
		assert.Contains(t, all, c.inAll, "what does the work of %s in all", c.name)
	}
}

// WRK-217: the parts with one owner, and the ones that reach customers, run in an
// engine only.
func TestWRK217_OnlyAnEngineRunsEngineLoops(t *testing.T) {
	t.Parallel()
	engineOnly := lo.Filter(components, func(c component, _ int) bool {
		return !lo.Contains(c.modes, config.ModeAPI) && !lo.Contains(c.modes, config.ModeGateway)
	})
	for _, loop := range []string{"scheduler", "outbox relay", "executor", "queue ticker", "webhook delivery", "usage reconcile", "database watchdog"} {
		assert.Contains(t, namesOf(engineOnly), loop)
	}
	engine := namesOf(componentsOf(config.ModeEngine))
	assert.NotContains(t, engine, "http api")
	assert.NotContains(t, engine, "grpc server")
	assert.NotContains(t, namesOf(componentsOf(config.ModeGateway)), "executor", "a gateway claims no runs")
}

// DUR-056: a singleton starts where its registry entry says: an api or gateway process
// runs none, so none of them asks for a singleton's lock.
func TestDUR056_SingletonsStartInAnEngineOnly(t *testing.T) {
	t.Parallel()
	byName := lo.KeyBy(components, func(c component) string { return c.name })
	for _, s := range scheduler.Singletons() {
		c, ok := byName[s.Component]
		if !assert.True(t, ok, "%s is started by %q, which is no component", s.Name, s.Component) {
			continue
		}
		assert.ElementsMatch(t, c.modes, s.Modes, "%s is started by %s", s.Name, c.name)
		assert.NotContains(t, c.modes, config.ModeAPI, s.Name)
		assert.NotContains(t, c.modes, config.ModeGateway, s.Name)
	}
}

// WRK-219: a component that cannot start ends the process, and what already runs
// is drained first.
func TestWRK219_FailedStartDrainsWhatRuns(t *testing.T) {
	t.Parallel()
	var events []string
	p := &process{cfg: &config.Config{}}
	err := p.serve(t.Context(), []component{
		{name: "first", start: func(p *process) error {
			p.onStop(func() { events = append(events, "stopped") })
			p.group.Go("service", func(ctx context.Context) error {
				<-ctx.Done()
				time.Sleep(10 * time.Millisecond)
				events = append(events, "drained")
				return nil
			})
			return nil
		}},
		{name: "second", start: func(*process) error { return errors.New("port taken") }},
		{name: "third", start: func(*process) error {
			events = append(events, "third")
			return nil
		}},
	})
	require.EqualError(t, err, "start second: port taken")
	assert.Equal(t, []string{"drained", "stopped"}, events)
}

// WRK-219: while a run in flight finishes, the process refuses new traffic but
// still answers its liveness check, which is what keeps it from being killed.
func TestWRK219_OpsListenerOutlivesTheDrain(t *testing.T) {
	t.Parallel()
	ctx, shutdown := context.WithCancel(t.Context())
	defer shutdown()
	draining, finish, started := make(chan struct{}), make(chan struct{}), make(chan struct{})
	cfg := &config.Config{Mode: config.ModeEngine, OpsBindAddr: "127.0.0.1", InternalSecret: "ops-secret"}
	p := &process{cfg: cfg}

	var base string
	done := make(chan error, 1)
	serving := tasks.New(t)
	defer serving.Wait()
	serving.Go(func() {
		done <- p.serve(ctx, []component{
			{name: "ops listener", start: startOps},
			{name: "run in flight", start: func(p *process) error {
				base = "http://" + p.ops.listener.Addr().String()
				status, body := opsGet(t, base+"/readyz")
				assert.Equal(t, http.StatusServiceUnavailable, status)
				assert.Contains(t, body, "starting")
				p.group.Go("service", func(ctx context.Context) error {
					<-ctx.Done()
					close(draining)
					<-finish
					return nil
				})
				close(started)
				return nil
			}},
		})
	})

	<-started
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status, _ := opsGet(c, base+"/readyz")
		assert.Equal(c, http.StatusOK, status)
	}, 5*time.Second, 5*time.Millisecond)

	shutdown()
	<-draining
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status, body := opsGet(c, base+"/readyz")
		assert.Equal(c, http.StatusServiceUnavailable, status)
		assert.Contains(c, body, "draining")
	}, 5*time.Second, 5*time.Millisecond)
	status, _ := opsGet(t, base+"/livez")
	assert.Equal(t, http.StatusOK, status, "a draining process is alive")

	close(finish)
	require.NoError(t, <-done)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/livez", http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err, "the listener is closed")
}

// WRK-218: a port that is taken refuses the start instead of leaving a process
// nobody can probe.
func TestWRK218_OpsPortTaken(t *testing.T) {
	t.Parallel()
	taken := httptest.NewServer(http.NotFoundHandler())
	defer taken.Close()
	p := &process{cfg: &config.Config{OpsBindAddr: "127.0.0.1", OpsPort: taken.Listener.Addr().(*net.TCPAddr).Port}}
	err := p.serve(t.Context(), []component{{name: "ops listener", start: startOps}})
	require.ErrorContains(t, err, "start ops listener: ops listener: ")
}

func opsGet(t require.TestingT, url string) (status int, body string) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	read, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(read)
}

// WRK-219: a signal is a clean stop in every mode, and a service manager reads the exit code. A
// component may end with the error of its canceled context, and may not hide one that fails.
func TestWRK219_ExitOfAStoppedProcess(t *testing.T) {
	t.Parallel()
	ends := func(with error) component {
		return component{name: "component", start: func(p *process) error {
			p.group.Go("service", func(ctx context.Context) error {
				<-ctx.Done()
				return with
			})
			return nil
		}}
	}
	canceled := ends(fmt.Errorf("stop the loop: %w", context.Canceled))
	lost := errors.New("the last write failed")
	// later ends after every other component has, so its error is not the first one.
	later := component{name: "later", start: func(p *process) error {
		p.group.Go("service", func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(20 * time.Millisecond)
			return lost
		})
		return nil
	}}
	fails := func(with error) component {
		return component{name: "fails", start: func(p *process) error {
			p.group.Go("service", func(context.Context) error { return with })
			return nil
		}}
	}
	tests := []struct {
		name    string
		signal  bool
		run     []component
		wantErr []error
		notIn   error
	}{
		{name: "a signal", signal: true, run: []component{ends(nil), canceled}},
		{name: "a signal and several canceled components", signal: true, run: []component{canceled, canceled, canceled}},
		{name: "a failure after a canceled component", signal: true, run: []component{canceled, later}, wantErr: []error{lost}, notIn: context.Canceled},
		{name: "a failure joined with a cancellation", signal: true, run: []component{ends(errors.Join(context.Canceled, lost))}, wantErr: []error{lost}},
		{name: "a component that fails by itself", run: []component{canceled, fails(lost)}, wantErr: []error{lost}, notIn: context.Canceled},
		{name: "a component that ends as if it was stopped", run: []component{ends(nil), fails(context.Canceled)}, wantErr: []error{context.Canceled}},
		{name: "a deadline is no cancellation", signal: true, run: []component{ends(context.DeadlineExceeded)}, wantErr: []error{context.DeadlineExceeded}},
	}
	for _, tt := range tests {
		t.Run("WRK-219 "+tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			p := &process{cfg: &config.Config{}}
			run := append(slices.Clone(tt.run), component{name: "signal", start: func(*process) error {
				if tt.signal {
					stop()
				}
				return nil
			}})
			err := p.serve(ctx, run)
			if len(tt.wantErr) == 0 {
				require.NoError(t, err)
				return
			}
			for _, want := range tt.wantErr {
				require.ErrorIs(t, err, want)
			}
			if tt.notIn != nil {
				require.NotErrorIs(t, err, tt.notIn)
			}
		})
	}
}
