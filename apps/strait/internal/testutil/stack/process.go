//go:build integration || crash

package stack

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/leonardomso/tick"

	"strait/internal/config"
	"strait/internal/crashpoint"
)

// Mode is the strait run mode a process starts in.
type Mode string

const (
	ModeAPI     Mode = config.ModeAPI
	ModeEngine  Mode = config.ModeEngine
	ModeGateway Mode = config.ModeGateway
	ModeAll     Mode = config.ModeAll
)

// ExecutorReadyLog is the log message a process writes once its executor polls
// the queue. Only engine and all processes run an executor.
const ExecutorReadyLog = "executor started"

// gatewayReadyLog is the log message of a gateway process, which has no executor, once workers can
// connect to it.
const gatewayReadyLog = "grpc server listening"

const logTailLines = 200

// What the database says when it refuses a statement: unscopedAccessLog is
// raised by testutil.TripUnscopedAccess.
const (
	unscopedAccessLog = "unscoped tenant access"
	rowSecurityLog    = "row-level security"
)

// signalWait bounds how long Kill waits for a process to exit after SIGKILL, and
// Pause for it to stop after SIGSTOP. Neither signal can be caught, so a process
// that has done neither by then is stuck in the kernel (such as an
// uninterruptible disk wait) and the test must fail instead of hanging.
const signalWait = 30 * time.Second

// stopPoll is how often Pause looks at the threads of a process.
const stopPoll = time.Millisecond

// ProcessSpec describes one strait process of a stack.
type ProcessSpec struct {
	// Name identifies the process in the stack and in failure output.
	Name string
	Mode Mode
	// Env is added to the stack environment for this process only. Set
	// crashpoint.EnvVar here to arm kill points.
	Env map[string]string
}

// Process is one strait process that the harness can kill and restart. Its
// HTTP port stays the same across restarts.
type Process struct {
	binary    string
	spec      ProcessSpec
	port      int
	baseEnv   map[string]string
	readyWait time.Duration

	// life holds the goroutine that reaps each incarnation. It ends when the
	// kernel reports the exit, which Kill always forces; Stack.Stop waits for it.
	life Goroutines

	mu       sync.Mutex
	cmd      *exec.Cmd
	done     chan struct{}
	exitErr  error
	paused   bool
	starts   int
	hits     map[crashpoint.Point]int
	logTail  []string
	logFile  *os.File
	refused  []string
	extraEnv map[string]string
	// selfKilled is set when the current incarnation wrote a crashpoint hit
	// line, so an exit can be told apart from an unexpected crash.
	selfKilled bool
	// stopped is set when the harness signalled the current incarnation to end.
	stopped bool
}

// NewProcess makes a process of binary that is not started yet. A stack makes its own; a test of the harness
// makes one of a stub binary.
func NewProcess(binary string, spec ProcessSpec, port int, baseEnv map[string]string, readyWait time.Duration) *Process {
	return &Process{
		binary:    binary,
		spec:      spec,
		port:      port,
		baseEnv:   baseEnv,
		readyWait: readyWait,
		hits:      make(map[crashpoint.Point]int),
		extraEnv:  make(map[string]string),
	}
}

// BinaryPath is the binary the next start runs.
func (p *Process) BinaryPath() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.binary
}

// WaitReaped waits until the goroutine that reaps each incarnation has ended,
// which is after the process exited and its logs were read.
func (p *Process) WaitReaped() { p.life.Wait() }

// ResidentBytes is the resident memory of the process, from /proc.
func (p *Process) ResidentBytes() (int64, error) {
	p.mu.Lock()
	pid := 0
	if p.cmd != nil && p.cmd.Process != nil {
		pid = p.cmd.Process.Pid
	}
	p.mu.Unlock()
	if pid == 0 {
		return 0, fmt.Errorf("process %s: not running", p.Name())
	}
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, fmt.Errorf("process %s: read its status: %w", p.Name(), err)
	}
	for line := range strings.Lines(string(body)) {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			kb, err := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), "kB")), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("process %s: read VmRSS: %w", p.Name(), err)
			}
			return kb << 10, nil
		}
	}
	return 0, fmt.Errorf("process %s: no VmRSS", p.Name())
}

// Spec is the spec the process was made from.
func (p *Process) Spec() ProcessSpec { return p.spec }

// ReadyWait bounds each start of the process.
func (p *Process) ReadyWait() time.Duration { return p.readyWait }

// BaseEnv is a copy of the stack environment the process starts with, before
// its spec and SetEnv add to it.
func (p *Process) BaseEnv() map[string]string { return maps.Clone(p.baseEnv) }

// Name returns the process name from its spec.
func (p *Process) Name() string { return p.spec.Name }

// ServesAPI reports whether the process serves the HTTP API.
func (p *Process) ServesAPI() bool { return p.spec.Mode == ModeAPI || p.spec.Mode == ModeAll }

// BaseURL is the address of the HTTP API, or of the ops listener of a process
// that serves no API.
func (p *Process) BaseURL() string { return fmt.Sprintf("http://127.0.0.1:%d", p.port) }

// SetEnv sets an environment variable for the next start, over the spec.
// An empty value is passed as empty, so SetEnv(crashpoint.EnvVar, "")
// disarms kill points the spec armed.
func (p *Process) SetEnv(key, value string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.extraEnv[key] = value
}

// UnsetEnv drops an earlier SetEnv, so the spec value applies again from the
// next start.
func (p *Process) UnsetEnv(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.extraEnv, key)
}

// Starts returns how many times the process was started.
func (p *Process) Starts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.starts
}

// CrashpointHits returns how many times each kill point killed the process.
func (p *Process) CrashpointHits() map[crashpoint.Point]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return maps.Clone(p.hits)
}

// RefusedStatementLogs returns the first log lines that report a statement row
// level security refused, for having no scope or the wrong one.
func (p *Process) RefusedStatementLogs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.refused)
}

// LogTail returns the last log lines of the process, across restarts.
func (p *Process) LogTail() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.logTail)
}

// Running reports whether the current incarnation has not exited.
func (p *Process) Running() bool {
	p.mu.Lock()
	done := p.done
	p.mu.Unlock()
	if done == nil {
		return false
	}
	select {
	case <-done:
		return false
	default:
		return true
	}
}

// Exited returns a channel closed when the current incarnation exits. It is
// nil before the first start.
func (p *Process) Exited() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done
}

// ExitCode is what the last incarnation exited with: 0 for a clean exit, and -1 when a signal
// ended it or it has not exited.
func (p *Process) ExitCode() int {
	if p.Running() {
		return -1
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.exitErr == nil {
		return 0
	}
	if exit, ok := errors.AsType[*exec.ExitError](p.exitErr); ok {
		return exit.ExitCode()
	}
	return -1
}

// SelfKilled reports whether the last incarnation died at a kill point.
func (p *Process) SelfKilled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.selfKilled
}

// Start launches the process and waits until it is ready: an API process
// answers /health, an engine process logged that its executor started, and a
// gateway that it listens. It fails if the process is already running.
func (p *Process) Start(ctx context.Context) error {
	if p.Running() {
		return fmt.Errorf("process %s: already running", p.spec.Name)
	}
	ready := make(chan struct{})
	var readyOnce sync.Once
	markReady := func() { readyOnce.Do(func() { close(ready) }) }

	// The process outlives the start deadline: Kill and Stop end it.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), p.binary, "serve", "--mode", string(p.spec.Mode))
	p.mu.Lock()
	env := maps.Clone(p.baseEnv)
	maps.Copy(env, p.spec.Env)
	maps.Copy(env, p.extraEnv)
	p.mu.Unlock()
	// A process opens one HTTP listener: the API's, or the ops listener of a mode
	// without one.
	env["PORT"] = strconv.Itoa(p.port)
	env["OPS_PORT"] = strconv.Itoa(p.port)
	cmd.Env = os.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	// A new process group lets SIGSTOP and SIGKILL reach the process even if
	// it ever forks, and keeps terminal signals of the test away from it.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("process %s: stdout pipe: %w", p.spec.Name, err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("process %s: stderr pipe: %w", p.spec.Name, err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("process %s: start: %w", p.spec.Name, err)
	}

	done := make(chan struct{})
	p.mu.Lock()
	p.cmd = cmd
	p.done = done
	p.exitErr = nil
	p.paused = false
	p.selfKilled = false
	p.stopped = false
	p.starts++
	p.mu.Unlock()

	// The reaper lives exactly as long as the child process: it ends when the
	// kernel reports the exit, which Kill always forces.
	p.life.Go("reap "+p.spec.Name, func() {
		// Wait must follow the pipe readers, or it closes the pipes under them.
		readErr := tick.ForEach(context.WithoutCancel(ctx), tick.NoLimit, "read logs of "+p.spec.Name, []io.Reader{stdout, stderr},
			func(_ context.Context, logs io.Reader) error { return p.scanLogs(logs, markReady) })
		waitErr := cmd.Wait()
		p.mu.Lock()
		p.exitErr = waitErr
		p.mu.Unlock()
		close(done)
		// A log nobody read can have held a kill point, or a refused statement.
		Raise(readErr)
	})

	if err := p.waitReady(ctx, ready, done); err != nil {
		_ = p.Kill()
		return err
	}
	return nil
}

// LogDirEnv names a directory that receives every line each process logs, in one file per
// process, across restarts, so a failed long run can be read past the last lines the harness keeps.
const LogDirEnv = "STRAIT_CRASH_LOG_DIR"

// Kill sends SIGKILL and waits for the process to exit. Killing a process
// that is not running is a no-op.
func (p *Process) Kill() error {
	_, err := p.TryKill()
	return err
}

// TryKill is Kill that also reports whether it sent the signal. It reports
// false when the process was not running, including when the process died by
// itself, at a kill point, before the signal; it then waits for that exit so
// SelfKilled is settled when it returns.
func (p *Process) TryKill() (sent bool, err error) {
	sent, err = p.Signal(syscall.SIGKILL)
	if err != nil {
		return false, err
	}
	done := p.Exited()
	if done == nil {
		return false, nil
	}
	select {
	case <-done:
	case <-time.After(signalWait):
		return sent, fmt.Errorf("process %s: still running %s after SIGKILL", p.spec.Name, signalWait)
	}
	if sent {
		p.mu.Lock()
		p.paused = false
		p.mu.Unlock()
	}
	return sent, nil
}

// Terminate sends SIGTERM and waits for a graceful exit. When ctx ends first
// it sends SIGKILL and returns the context error.
func (p *Process) Terminate(ctx context.Context) error {
	if err := p.Resume(); err != nil {
		return err
	}
	sent, err := p.Signal(syscall.SIGTERM)
	if err != nil || !sent {
		return err
	}
	select {
	case <-p.Exited():
		return nil
	case <-ctx.Done():
		if err := p.Kill(); err != nil {
			return err
		}
		return fmt.Errorf("process %s: graceful exit: %w", p.spec.Name, ctx.Err())
	}
}

// Pause stops the process with SIGSTOP and returns once every thread has
// stopped. A paused process holds its database connections and claims but runs
// no code until Resume.
//
// The wait matters: kill returns when the signal is queued, and on a busy
// machine the process goes on serving requests until its threads take it.
func (p *Process) Pause() error {
	sent, err := p.Signal(syscall.SIGSTOP)
	if err != nil || !sent {
		return err
	}
	p.mu.Lock()
	p.paused = true
	pid := p.cmd.Process.Pid
	p.mu.Unlock()

	for deadline := time.Now().Add(signalWait); ; {
		stopped, err := threadsStopped(pid)
		if err != nil {
			return fmt.Errorf("process %s: pause: %w", p.spec.Name, err)
		}
		if stopped {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("process %s: not stopped %s after SIGSTOP", p.spec.Name, signalWait)
		}
		time.Sleep(stopPoll)
	}
}

// Resume continues a paused process with SIGCONT. Resuming a process that
// is not paused is a no-op. It needs no wait: SIGCONT wakes every stopped
// thread before kill returns.
func (p *Process) Resume() error {
	p.mu.Lock()
	paused := p.paused
	p.mu.Unlock()
	if !paused {
		return nil
	}
	if _, err := p.Signal(syscall.SIGCONT); err != nil {
		return err
	}
	p.mu.Lock()
	p.paused = false
	p.mu.Unlock()
	return nil
}

// Restart kills the process if it runs, then starts it again and waits until
// it is ready.
func (p *Process) Restart(ctx context.Context) error {
	if err := p.Kill(); err != nil {
		return err
	}
	return p.Start(ctx)
}

// DiedOnItsOwn reports whether the last incarnation is down although the
// harness did not signal it and it did not die at a kill point.
func (p *Process) DiedOnItsOwn() bool {
	if p.Running() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done != nil && !p.selfKilled && !p.stopped
}

// Signal sends sig to the current incarnation's process group. It returns false
// when the process is not running.
func (p *Process) Signal(sig syscall.Signal) (bool, error) {
	p.mu.Lock()
	cmd := p.cmd
	done := p.done
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil || done == nil {
		return false, nil
	}
	select {
	case <-done:
		return false, nil
	default:
	}
	if err := syscall.Kill(-cmd.Process.Pid, sig); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return false, nil
		}
		return true, fmt.Errorf("process %s: send %v: %w", p.spec.Name, sig, err)
	}
	if sig == syscall.SIGKILL || sig == syscall.SIGTERM {
		p.mu.Lock()
		p.stopped = true
		p.mu.Unlock()
	}
	return true, nil
}

// writeLogFile appends line to the process's file under LogDirEnv. The caller holds p.mu.
func (p *Process) writeLogFile(line string) {
	dir := os.Getenv(LogDirEnv)
	if dir == "" {
		return
	}
	if p.logFile == nil {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return
		}
		f, err := os.OpenFile(filepath.Join(dir, p.spec.Name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return
		}
		p.logFile = f
	}
	_, _ = p.logFile.WriteString(line + "\n")
}

func (p *Process) readyLog() string {
	if p.spec.Mode == ModeGateway {
		return gatewayReadyLog
	}
	return ExecutorReadyLog
}

// scanLogs reads the log until the process closes it. After an error it still empties the
// pipe, because a full one stops the process.
func (p *Process) scanLogs(r io.Reader, markReady func()) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		p.mu.Lock()
		p.logTail = append(p.logTail, line)
		p.writeLogFile(line)
		if len(p.logTail) > logTailLines {
			p.logTail = p.logTail[len(p.logTail)-logTailLines:]
		}
		if len(p.refused) < logTailLines && (strings.Contains(line, unscopedAccessLog) || strings.Contains(line, rowSecurityLog)) {
			p.refused = append(p.refused, line)
		}
		if name, ok := strings.CutPrefix(line, crashpoint.HitMarker); ok {
			p.hits[crashpoint.Point(strings.TrimSpace(name))]++
			p.selfKilled = true
		}
		p.mu.Unlock()
		if strings.Contains(line, p.readyLog()) {
			markReady()
		}
	}
	if err := sc.Err(); err != nil {
		_, _ = io.Copy(io.Discard, r)
		return fmt.Errorf("process %s: read its log: %w", p.spec.Name, err)
	}
	return nil
}

func (p *Process) waitReady(ctx context.Context, ready, done <-chan struct{}) error {
	ctx, cancel := context.WithTimeout(ctx, p.readyWait)
	defer cancel()
	if !p.ServesAPI() {
		select {
		case <-ready:
			return nil
		case <-done:
			return fmt.Errorf("process %s: exited before ready: %w", p.spec.Name, p.lastExitErr())
		case <-ctx.Done():
			return fmt.Errorf("process %s: not ready: %w", p.spec.Name, ctx.Err())
		}
	}
	client := &http.Client{Timeout: time.Second}
	poll := time.NewTicker(readyPoll)
	defer poll.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.BaseURL()+"/health", http.NoBody)
		if err != nil {
			return fmt.Errorf("process %s: health request: %w", p.spec.Name, err)
		}
		if resp, err := client.Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				if p.spec.Mode == ModeAll {
					// all mode also needs its executor before it counts as ready.
					select {
					case <-ready:
						return nil
					case <-done:
						return fmt.Errorf("process %s: exited before ready: %w", p.spec.Name, p.lastExitErr())
					case <-ctx.Done():
						return fmt.Errorf("process %s: executor not ready: %w", p.spec.Name, ctx.Err())
					}
				}
				return nil
			}
		}
		select {
		case <-done:
			return fmt.Errorf("process %s: exited before ready: %w", p.spec.Name, p.lastExitErr())
		case <-ctx.Done():
			return fmt.Errorf("process %s: not ready: %w", p.spec.Name, ctx.Err())
		case <-poll.C:
		}
	}
}

func (p *Process) lastExitErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.exitErr == nil {
		return errors.New("exit status 0")
	}
	return p.exitErr
}
