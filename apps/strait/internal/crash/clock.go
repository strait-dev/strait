//go:build crash

package crash

import (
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
	clockBinaryDir  string
	errClockBinary  error
)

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
// process's clock by rewriting the file. It uses only packages that package
// time already imports.
const clockOverlaySource = `package time

import (
	"sync/atomic"
	"syscall"
)

var straitCrashClockOffset atomic.Int64

func init() {
	path, ok := syscall.Getenv("` + ClockFileEnv + `")
	if !ok || path == "" {
		return
	}
	if v, ok := straitCrashClockRead(path); ok {
		straitCrashClockOffset.Store(v)
	}
	go func() {
		for {
			Sleep(50 * Millisecond)
			if v, ok := straitCrashClockRead(path); ok {
				straitCrashClockOffset.Store(v)
			}
		}
	}()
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
		clockBinaryPath, errClockBinary = buildClockBinary()
	})
	if errClockBinary != nil {
		tb.Fatalf("crash harness: %v", errClockBinary)
	}
	return clockBinaryPath
}

func buildClockBinary() (string, error) {
	out, err := exec.Command("go", "env", "GOROOT").Output()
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
	clockBinaryDir = dir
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
	cmd := exec.Command("go", "build", "-tags", "crash", "-overlay", overlayPath, "-o", bin, "strait/cmd/strait")
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build strait clock binary: %w\n%s", err, out)
	}
	return bin, nil
}

// Clock is the wall clock offset of one process started from ClockBinary.
// Set rewrites the offset file, and the running process picks the new
// offset up within 50 ms, so Set both skews a clock and steps it.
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
		tb.Fatalf("crash harness: %v", err)
	}
	return c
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

// Offset returns the offset last set.
func (c *Clock) Offset() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.set
}

// UseClock makes p start from the clock binary and read its offset from c,
// from the next start. Restart the process to apply it.
func (p *Process) UseClock(binary string, c *Clock) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.binary = binary
	p.extraEnv[ClockFileEnv] = c.path
}
