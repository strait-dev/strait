//go:build unix

package wftrace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// killedEnv makes the test binary a process that records two steps to the file
// it names and then kills itself, as a crash test does at a crash point.
const killedEnv = "WFTRACE_TEST_KILLED"

func TestMain(m *testing.M) {
	if path := os.Getenv(killedEnv); path != "" {
		recordAndDie(path)
	}
	os.Exit(m.Run())
}

func recordAndDie(path string) {
	r, err := Create(path, Vars{}, Run("queued"), Step("1", 0))
	if err == nil {
		err = r.Record("Claim", nil, Run("running"), Set("claim", 1))
	}
	if err == nil {
		err = r.Record("Save", []any{1}, Step("1", 1))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	time.Sleep(time.Minute)
	os.Exit(3)
}

func TestKilledProcessKeepsItsLines(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-214 SPECS-033 the lines written before a SIGKILL stay, and the next process goes on from them", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "run.jsonl")
		cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$")
		cmd.Env = append(os.Environ(), killedEnv+"="+path)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		require.True(t, ok, "the process must die: %v %s", err, stderr.String())
		status, ok := exitErr.Sys().(syscall.WaitStatus)
		require.True(t, ok)
		require.True(t, status.Signaled() && status.Signal() == syscall.SIGKILL, "ended with %v: %s", err, stderr.String())

		r, err := Resume(path, Vars{})
		require.NoError(t, err)
		require.NoError(t, r.Record("Complete", []any{1}, Run("completed")))
		require.NoError(t, r.Close())
		assert.Equal(t, []string{
			`{"state":{"journal":{"1":0},"run":"queued"}}`,
			`{"action":"Claim","state":{"claim":1,"journal":{"1":0},"run":"running"}}`,
			`{"action":"Save","params":[1],"state":{"claim":1,"journal":{"1":1},"run":"running"}}`,
			`{"action":"Complete","params":[1],"state":{"claim":1,"journal":{"1":1},"run":"completed"}}`,
		}, lines(t, r))
	})
}
