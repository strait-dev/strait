//go:build integration || crash

package stack

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ClockFileEnv names the file a clock binary reads its wall clock offset
// from, in whole seconds. A process started without it runs on the real
// clock.
const ClockFileEnv = "STRAIT_CRASH_CLOCK_FILE"

var (
	clockBinaryOnce sync.Once
	clockBinaryPath string
	errClockBinary  error
)

// clockBuildDirs are the temporary directories the clock overlay builds went
// to, removed by RemoveBuiltBinaries.
var clockBuildDirs dirList

type dirList struct {
	mu   sync.Mutex
	dirs []string
}

func (l *dirList) add(dir string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dirs = append(l.dirs, dir)
}

func (l *dirList) removeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, dir := range l.dirs {
		_ = os.RemoveAll(dir)
	}
	l.dirs = nil
}

// clockNowCall is the first line of time.Now in the Go standard library. The
// overlay adds the offset right after it, so only the wall clock moves: the
// monotonic reading that timers, tickers, and time.Since use stays real, as it
// does when an operating system steps its clock.
const clockNowCall = "func Now() Time {\n\tsec, nsec, mono := runtimeNow()\n"

// clockOverlaySource is added to package time in the clock binary. The
// runtime calls time.Now from timer code on the system stack, where no
// syscall and no stack growth is allowed, so time.Now only loads the offset.
// A goroutine that package time starts at init, only when ClockFileEnv is
// set, rereads the offset file every 50 ms, so a test can step a running
// process's clock by rewriting the file. Each time the offset changes it writes
// the value it applied to the file's ".applied" sibling, which Clock.WaitApplied
// reads. It uses only packages that package time already imports.
const clockOverlaySource = `package time

import (
	"sync/atomic"
	"syscall"
)

var (
	straitCrashClockOffset atomic.Int64
	straitCrashClockActed  atomic.Bool
)

func init() {
	path, ok := syscall.Getenv("` + ClockFileEnv + `")
	if !ok || path == "" {
		return
	}
	straitCrashClockApply(path)
	go func() {
		for {
			Sleep(50 * Millisecond)
			straitCrashClockApply(path)
		}
	}()
}

// straitCrashClockApply reads the offset file, applies a new offset, and
// reports it in the ".applied" file, so the harness knows the process sees it.
func straitCrashClockApply(path string) {
	v, ok := straitCrashClockRead(path)
	if !ok {
		return
	}
	if straitCrashClockActed.Load() && v == straitCrashClockOffset.Load() {
		return
	}
	straitCrashClockOffset.Store(v)
	straitCrashClockActed.Store(true)
	straitCrashClockAck(path, v)
}

func straitCrashClockAck(path string, v int64) {
	var buf [24]byte
	i := len(buf)
	i--
	buf[i] = '\n'
	n := v
	if n < 0 {
		n = -n
	}
	for {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
		if n == 0 {
			break
		}
	}
	if v < 0 {
		i--
		buf[i] = '-'
	}
	tmp := path + ".applied.tmp"
	fd, err := syscall.Open(tmp, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_TRUNC, 0o600)
	if err != nil {
		return
	}
	_, werr := syscall.Write(fd, buf[i:])
	syscall.Close(fd)
	if werr != nil {
		return
	}
	syscall.Rename(tmp, path+".applied")
}

//go:nosplit
func straitCrashClockSeconds() int64 {
	return straitCrashClockOffset.Load()
}

func straitCrashClockRead(path string) (int64, bool) {
	fd, err := syscall.Open(path, syscall.O_RDONLY, 0)
	if err != nil {
		return 0, false
	}
	defer syscall.Close(fd)
	var buf [32]byte
	n, err := syscall.Read(fd, buf[:])
	if err != nil || n <= 0 {
		return 0, false
	}
	var v int64
	neg := false
	digits := 0
	for i := 0; i < n; i++ {
		c := buf[i]
		switch {
		case c == '-' && i == 0:
			neg = true
		case c >= '0' && c <= '9':
			v = v*10 + int64(c-'0')
			digits++
		case c == '\n' || c == ' ':
		default:
			return 0, false
		}
	}
	if digits == 0 {
		return 0, false
	}
	if neg {
		v = -v
	}
	return v, true
}
`

// ClockBinary returns a strait binary built like Binary, with time.Now
// patched to add the offset in the file named by ClockFileEnv to the wall
// clock. It is how the clock tests give one engine process a skewed or
// jumping clock while Postgres and the other processes keep the real one:
// Go reads the clock through the vDSO, so libfaketime cannot reach it. The
// patch is applied with go build -overlay and never touches the toolchain on
// disk. The build runs once per test binary.
func ClockBinary(tb testing.TB) string {
	tb.Helper()
	clockBinaryOnce.Do(func() {
		clockBinaryPath, errClockBinary = BuildClockBinary("strait/cmd/strait")
	})
	if errClockBinary != nil {
		tb.Fatalf("stack: %v", errClockBinary)
	}
	return clockBinaryPath
}

// BuildClockBinary builds target with the clock overlay into a new temporary
// directory and returns the binary's path. ClockBinary builds strait/cmd/strait
// once; a test of the overlay builds a program of its own.
func BuildClockBinary(target string) (string, error) {
	out, err := exec.CommandContext(context.Background(), "go", "env", "GOROOT").Output()
	if err != nil {
		return "", fmt.Errorf("find GOROOT: %w", err)
	}
	timeDir := filepath.Join(strings.TrimSpace(string(out)), "src", "time")
	src, err := os.ReadFile(filepath.Join(timeDir, "time.go"))
	if err != nil {
		return "", fmt.Errorf("read time.go: %w", err)
	}
	if strings.Count(string(src), clockNowCall) != 1 {
		return "", fmt.Errorf("clock binary: time.Now in %s no longer starts with the runtimeNow call the overlay patches; update clockNowCall", timeDir)
	}
	patched := strings.Replace(string(src), clockNowCall, clockNowCall+"\tsec += straitCrashClockSeconds()\n", 1)

	dir, err := os.MkdirTemp("", "strait-crash-clock-")
	if err != nil {
		return "", fmt.Errorf("create clock binary dir: %w", err)
	}
	clockBuildDirs.add(dir)
	patchedPath := filepath.Join(dir, "time.go")
	addedPath := filepath.Join(dir, "zz_strait_crash_clock.go")
	if err := os.WriteFile(patchedPath, []byte(patched), 0o600); err != nil {
		return "", fmt.Errorf("write patched time.go: %w", err)
	}
	if err := os.WriteFile(addedPath, []byte(clockOverlaySource), 0o600); err != nil {
		return "", fmt.Errorf("write clock overlay: %w", err)
	}
	overlay, err := json.Marshal(map[string]map[string]string{"Replace": {
		filepath.Join(timeDir, "time.go"):                  patchedPath,
		filepath.Join(timeDir, "zz_strait_crash_clock.go"): addedPath,
	}})
	if err != nil {
		return "", fmt.Errorf("encode overlay: %w", err)
	}
	overlayPath := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(overlayPath, overlay, 0o600); err != nil {
		return "", fmt.Errorf("write overlay: %w", err)
	}
	bin := filepath.Join(dir, "strait")
	cmd := exec.CommandContext(context.Background(), "go", "build", "-tags", "crash", "-overlay", overlayPath, "-o", bin, target)
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build strait clock binary: %w\n%s", err, out)
	}
	return bin, nil
}

// Clock is the wall clock offset of one process started from ClockBinary.
// Set rewrites the offset file, and the running process picks the new
// offset up within 50 ms, so Set both skews a clock and steps it. WaitApplied
// returns once the process confirms it sees the offset.
type Clock struct {
	path string
	mu   sync.Mutex
	set  time.Duration
}

// NewClock creates an offset file at zero offset.
func NewClock(tb testing.TB) *Clock {
	tb.Helper()
	c := &Clock{path: filepath.Join(tb.TempDir(), "clock-offset")}
	if err := c.Set(0); err != nil {
		tb.Fatalf("stack: %v", err)
	}
	return c
}

// Path is the offset file, which a process reads through ClockFileEnv.
func (c *Clock) Path() string { return c.path }

// Offset is the offset last set.
func (c *Clock) Offset() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.set
}

// Set moves the clock to real time plus offset, rounded to whole seconds.
func (c *Clock) Set(offset time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	secs := int64(offset.Round(time.Second) / time.Second)
	// Write then rename, so the process never reads a half-written file.
	tmp := c.path + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(secs, 10)+"\n"), 0o600); err != nil {
		return fmt.Errorf("write clock offset: %w", err)
	}
	if err := os.Rename(tmp, c.path); err != nil {
		return fmt.Errorf("install clock offset: %w", err)
	}
	c.set = time.Duration(secs) * time.Second
	return nil
}

// WaitApplied waits until the process that reads this clock has applied the
// offset last set, which its ".applied" file confirms, or ctx ends. It fails
// for a clock whose process is not running.
func (c *Clock) WaitApplied(ctx context.Context) error {
	c.mu.Lock()
	want := int64(c.set / time.Second)
	c.mu.Unlock()
	for {
		raw, err := os.ReadFile(c.path + ".applied")
		if err == nil {
			if got, perr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); perr == nil && got == want {
				return nil
			}
		}
		if err := SleepCtx(ctx, 10*time.Millisecond); err != nil {
			return fmt.Errorf("wait for the process to apply clock offset %ds: %w", want, err)
		}
	}
}

// UseClock makes p start from the clock binary and read its offset from c,
// from the next start. Restart the process to apply it.
func (p *Process) UseClock(binary string, c *Clock) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.binary = binary
	p.extraEnv[ClockFileEnv] = c.path
}
