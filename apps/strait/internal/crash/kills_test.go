//go:build crash

package crash

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"strait/internal/crashpoint"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubProcess starts a shell script as a worker-mode process. The script logs
// the ready line and then behaves as mode says: "live" sleeps until killed,
// "selfkill" logs a kill point hit and kills itself, "crash" exits with a
// failure and no hit line.
func stubProcess(t *testing.T, mode string) *Process {
	t.Helper()
	script := fmt.Sprintf(`#!/bin/sh
echo "%s"
case "$STUB_MODE" in
selfkill)
	sleep 0.3
	echo "%s%s" >&2
	kill -9 $$
	;;
crash)
	sleep 0.3
	exit 3
	;;
*)
	exec sleep 600
	;;
esac
`, workerReadyLog, crashpoint.HitMarker, crashpoint.WorkerAfterClaim)
	path := filepath.Join(t.TempDir(), "strait-stub")
	require.NoError(t, os.WriteFile(path, []byte(script), 0o700)) //nolint:gosec // a test script the test runs
	p := newProcess(path, ProcessSpec{Name: "stub-" + mode, Mode: ModeWorker}, 1, map[string]string{"STUB_MODE": mode}, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, p.Start(ctx))
	t.Cleanup(func() {
		_ = p.Kill()
		p.life.Wait()
	})
	return p
}

// TestKillVictimCounting proves the kill loop counts what ended a victim: a
// harness kill only when it sent the signal, a self-kill when the victim died
// at its kill point before the signal, and an unexpected exit otherwise. A
// victim that dies between the loop's check and its signal must not be counted
// as a harness kill, or the self-kill is lost.
func TestKillVictimCounting(t *testing.T) {
	t.Run("a live victim is a harness kill", func(t *testing.T) {
		p := stubProcess(t, "live")
		var stats KillStats
		require.NoError(t, killVictim(p, &stats))
		assert.Equal(t, KillStats{Total: 1, Harness: 1}, stats)
		assert.False(t, p.Running())
		assert.False(t, p.SelfKilled())
	})

	t.Run("a victim that died at its kill point before the signal is a self-kill", func(t *testing.T) {
		p := stubProcess(t, "selfkill")
		select {
		case <-p.Exited():
		case <-time.After(10 * time.Second):
			t.Fatal("the stub did not kill itself")
		}
		var stats KillStats
		require.NoError(t, killVictim(p, &stats))
		assert.Equal(t, KillStats{Total: 1, Crashpoint: 1}, stats)
		assert.Equal(t, 1, p.CrashpointHits()[crashpoint.WorkerAfterClaim])
	})

	t.Run("a victim that exited without a kill point is unexpected", func(t *testing.T) {
		p := stubProcess(t, "crash")
		select {
		case <-p.Exited():
		case <-time.After(10 * time.Second):
			t.Fatal("the stub did not exit")
		}
		var stats KillStats
		require.NoError(t, killVictim(p, &stats))
		assert.Equal(t, KillStats{Unexpected: 1}, stats)
	})
}

// TestTryKillReportsTheSignal proves TryKill reports whether it sent SIGKILL.
func TestTryKillReportsTheSignal(t *testing.T) {
	p := stubProcess(t, "live")
	sent, err := p.TryKill()
	require.NoError(t, err)
	assert.True(t, sent, "a running process gets the signal")
	sent, err = p.TryKill()
	require.NoError(t, err)
	assert.False(t, sent, "a process that already exited gets none")
}
