//go:build integration

package conformance

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

const (
	appStartTimeout = 2 * time.Minute
	appStopTimeout  = 30 * time.Second
	// crashExitCode is the code the app exits with when its crash switch fires.
	crashExitCode = 86
	// signingSecret is the secret the app signs and checks the calls of serve() with: 32 to 4096 characters.
	signingSecret = "conformance-sdk-signing-secret-0123456789abcdef"
)

// sdkApp is how the suite starts the SDK's conformance app: a command, run in a directory, that takes start
// or register as its last argument and reads everything else from its environment.
type sdkApp struct {
	dir     string
	command []string
}

// appEnv is the environment of one process of the app.
type appEnv struct {
	mode, codeVersion string
	port              int
	apiURL, apiKey    string
	workerAddr        string
	crashAfter        string
}

func (e appEnv) list() []string {
	out := os.Environ()
	for name, value := range map[string]string{
		"STRAIT_CONFORMANCE_MODE":        e.mode,
		"STRAIT_CODE_VERSION":            e.codeVersion,
		"PORT":                           strconv.Itoa(e.port),
		"STRAIT_API_URL":                 e.apiURL,
		"STRAIT_API_KEY":                 e.apiKey,
		"STRAIT_WORKER_ADDR":             e.workerAddr,
		"STRAIT_CONFORMANCE_URL":         "http://127.0.0.1:" + strconv.Itoa(e.port) + "/api/strait",
		"STRAIT_CONFORMANCE_CRASH_AFTER": e.crashAfter,
	} {
		if value != "" {
			out = append(out, name+"="+value)
		}
	}
	// A worker without a secret takes the assignments of jobs that have none, as the worker rows of the
	// suite do.
	if e.mode == "serve" {
		out = append(out, "STRAIT_SIGNING_SECRET="+signingSecret)
	}
	return out
}

// appProcess is one running process of the app.
type appProcess struct {
	t       *testing.T
	name    string
	process *exec.Cmd
	port    int
	ended   chan struct{}
	// code is the exit code, once ended is closed.
	code int

	mu  sync.Mutex
	log bytes.Buffer
}

// register runs the app's register command and waits for it to exit 0.
func (a sdkApp) register(t *testing.T, env appEnv) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), appStartTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, a.command[0], append(a.command[1:], "register")...) // #nosec G204 -- the command of the SDK under test, from the flags of the test
	cmd.Dir, cmd.Env = a.dir, env.list()
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "register %s: %s", env.codeVersion, out)
}

// start starts the app and returns once /healthz answers 200 and the app printed its ready line. The process
// is stopped with SIGTERM when the test ends, unless it already exited.
func (a sdkApp) start(t *testing.T, name string, env appEnv) *appProcess {
	t.Helper()
	p := a.launch(t, name, env)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		select {
		case <-p.ended:
			require.Fail(c, "the app exited", "code %d", p.code)
			return
		default:
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(env.port)+"/healthz", http.NoBody)
		require.NoError(c, err)
		resp, err := http.DefaultClient.Do(req)
		if assert.NoError(c, err) {
			_ = resp.Body.Close()
			assert.Equal(c, http.StatusOK, resp.StatusCode)
		}
		assert.Contains(c, p.output(), `"message":"conformance app ready"`)
	}, appStartTimeout, 100*time.Millisecond, "the app %s did not become ready:\n%s", name, p.output())
	return p
}

// launch starts the process without waiting for it to be ready.
func (a sdkApp) launch(t *testing.T, name string, env appEnv) *appProcess {
	t.Helper()
	cmd := exec.Command(a.command[0], append(a.command[1:], "start")...) //nolint:noctx // SIGTERM ends it, so that it drains
	cmd.Dir, cmd.Env = a.dir, env.list()
	p := &appProcess{t: t, name: name, process: cmd, port: env.port, ended: make(chan struct{})}
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = &lockedWriter{p: p}
	require.NoError(t, cmd.Start())
	waiter := tasks.New(t)
	waiter.Go(func() {
		defer close(p.ended)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
		for scanner.Scan() {
			p.mu.Lock()
			p.log.Write(scanner.Bytes())
			p.log.WriteByte('\n')
			p.mu.Unlock()
		}
		_, _ = io.Copy(io.Discard, stdout)
		err := cmd.Wait()
		p.code = 0
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			p.code = exit.ExitCode()
		} else if err != nil {
			p.code = -1
		}
	})
	t.Cleanup(func() {
		p.stop()
		waiter.Wait()
		if t.Failed() {
			t.Logf("app %s log:\n%s", name, p.output())
		}
	})
	return p
}

// stop sends SIGTERM and waits for the exit, and returns the exit code.
func (p *appProcess) stop() int {
	select {
	case <-p.ended:
		return p.code
	default:
	}
	_ = p.process.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.ended:
	case <-time.After(appStopTimeout):
		_ = p.process.Process.Kill()
		<-p.ended
		assert.Fail(p.t, "the app did not stop on SIGTERM", p.name)
	}
	return p.code
}

// wait waits for the process to exit on its own and returns its exit code.
func (p *appProcess) wait(timeout time.Duration) (int, error) {
	select {
	case <-p.ended:
		return p.code, nil
	case <-time.After(timeout):
		return 0, fmt.Errorf("the app %s still runs after %s", p.name, timeout)
	}
}

func (p *appProcess) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log.String()
}

// lines are the JSON lines the app printed that contain text.
func (p *appProcess) lines(text string) []string {
	var out []string
	for line := range strings.SplitSeq(p.output(), "\n") {
		if strings.Contains(line, text) {
			out = append(out, line)
		}
	}
	return out
}

type lockedWriter struct{ p *appProcess }

func (w *lockedWriter) Write(b []byte) (int, error) {
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	return w.p.log.Write(b)
}
