//go:build crash

package crashpoint

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParse(t *testing.T) {
	t.Parallel()

	all := func(p float64) map[Point]float64 {
		out := make(map[Point]float64)
		for _, n := range Names() {
			out[n] = p
		}
		return out
	}
	withOverride := all(0.01)
	withOverride[WorkerAfterClaim] = 0.5

	tests := []struct {
		name    string
		spec    string
		want    map[Point]float64
		wantErr string
	}{
		{name: "empty spec arms nothing", spec: "", want: map[Point]float64{}},
		{name: "bare name means always", spec: string(WorkerAfterClaim), want: map[Point]float64{WorkerAfterClaim: 1}},
		{name: "probability per point", spec: " worker.after_dispatch = 0.25 ,worker.after_complete=0", want: map[Point]float64{WorkerAfterDispatch: 0.25, WorkerAfterComplete: 0}},
		{name: "star arms every point", spec: "*=0.01", want: all(0.01)},
		{name: "later entry overrides star", spec: "*=0.01," + string(WorkerAfterClaim) + "=0.5", want: withOverride},
		{name: "unknown point", spec: "worker.after_claimm", wantErr: `unknown kill point "worker.after_claimm"`},
		{name: "probability above one", spec: string(WorkerAfterClaim) + "=1.5", wantErr: "outside [0, 1]"},
		{name: "probability not a number", spec: string(WorkerAfterClaim) + "=often", wantErr: "is not a number"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := Parse(tt.spec)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// helperEnv makes the test binary act as a process that hits one kill point.
const helperEnv = "CRASHPOINT_TEST_HELPER"

func TestMain(m *testing.M) {
	if name := os.Getenv(helperEnv); name != "" {
		Hit(Point(name))
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runHelper(t *testing.T, spec string, point Point) (*exec.ExitError, string) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$") //nolint:gosec // re-runs this test binary
	cmd.Env = append(os.Environ(), helperEnv+"="+string(point), EnvVar+"="+spec)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	var exitErr *exec.ExitError
	if err != nil {
		require.ErrorAs(t, err, &exitErr)
	}
	return exitErr, stderr.String()
}

func TestHitKillsTheProcessWithSIGKILL(t *testing.T) {
	t.Parallel()

	exitErr, stderr := runHelper(t, string(WorkerBeforeDispatch), WorkerBeforeDispatch)
	require.NotNil(t, exitErr, "the process must die at an armed kill point")
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	assert.True(t, status.Signaled())
	assert.Equal(t, syscall.SIGKILL, status.Signal())
	assert.Contains(t, stderr, HitMarker+string(WorkerBeforeDispatch))
}

func TestHitSkipsPointsThatAreNotArmed(t *testing.T) {
	t.Parallel()

	exitErr, stderr := runHelper(t, string(WorkerAfterClaim)+"=1,"+string(WorkerBeforeDispatch)+"=0", WorkerBeforeDispatch)
	assert.Nil(t, exitErr, stderr)
	assert.NotContains(t, stderr, HitMarker)
}

func TestHitExitsOnABadSpec(t *testing.T) {
	t.Parallel()

	exitErr, stderr := runHelper(t, "worker.nope", WorkerAfterClaim)
	require.NotNil(t, exitErr)
	assert.Equal(t, 2, exitErr.ExitCode())
	assert.Contains(t, stderr, "invalid "+EnvVar)
}
