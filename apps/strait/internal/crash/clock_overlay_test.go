//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/stack"
)

// clockProbeProgram prints the wall clock's Unix seconds each time it reads a
// line from stdin.
const clockProbeProgram = `package main

import (
	"bufio"
	"fmt"
	"os"
	"time"
)

func main() {
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		fmt.Println(time.Now().Unix())
	}
}
`

// TestClockOverlayAppliesOffset proves the clock overlay moves the wall clock
// of a running process, and that Clock.WaitApplied returns only once the
// process reads the new offset: the first read after it must already show it.
func TestClockOverlayAppliesOffset(t *testing.T) {
	src := filepath.Join(t.TempDir(), "main.go")
	require.NoError(t, os.WriteFile(src, []byte(clockProbeProgram), 0o600))
	bin, err := stack.BuildClockBinary(src)
	require.NoError(t, err)

	clock := NewClock(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin)
	cmd.Env = append(os.Environ(), ClockFileEnv+"="+clock.Path())
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	})
	out := bufio.NewScanner(stdout)
	read := func() time.Time {
		t.Helper()
		_, err := stdin.Write([]byte("\n"))
		require.NoError(t, err)
		require.True(t, out.Scan(), "the probe printed nothing")
		secs, err := strconv.ParseInt(strings.TrimSpace(out.Text()), 10, 64)
		require.NoError(t, err)
		return time.Unix(secs, 0)
	}

	require.NoError(t, clock.WaitApplied(ctx))
	assert.WithinDuration(t, time.Now(), read(), 2*time.Second, "an unset clock runs on real time")
	for _, offset := range []time.Duration{time.Hour, -time.Hour, 0} {
		require.NoError(t, clock.Set(offset))
		require.NoError(t, clock.WaitApplied(ctx))
		assert.WithinDuration(t, time.Now().Add(offset), read(), 2*time.Second, "offset %s", offset)
	}
}
