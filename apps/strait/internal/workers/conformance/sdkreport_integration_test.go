//go:build integration

package conformance

import (
	"cmp"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/workers/protocol"
)

// caseAt is where a case runs: the releases of the server, how it is deployed, and the mode of the app.
type caseAt struct {
	release, deployment, mode string
}

// report collects how each case of TestSDK ended, and writes the result file.
type report struct {
	mu    sync.Mutex
	cases []protocol.ConformanceCase
	// workerProtocols are the protocol versions the SDK's worker stated.
	workerProtocols []string
}

func newReport() *report { return &report{} }

// track records whether the case of t passed, once it has ended. Call it first in the subtest of the case.
func (r *report) track(t *testing.T, at caseAt, name string) {
	t.Helper()
	t.Cleanup(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.cases = append(r.cases, protocol.ConformanceCase{
			Release: at.release, Deployment: at.deployment, Mode: at.mode, Name: name, Passed: !t.Failed() && !t.Skipped(),
		})
	})
}

// stated records the protocol version the SDK's worker stated in its registration.
func (r *report) stated(version string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if version != "" && !slices.Contains(r.workerProtocols, version) {
		r.workerProtocols = append(r.workerProtocols, version)
	}
}

// result is the result of the cases so far. A protocol is passed when every case of its mode passed.
func (r *report) result(commit string) protocol.ConformanceResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	passed := func(mode string) bool {
		return slices.ContainsFunc(r.cases, func(c protocol.ConformanceCase) bool { return c.Mode == mode }) &&
			!slices.ContainsFunc(r.cases, func(c protocol.ConformanceCase) bool { return c.Mode == mode && !c.Passed })
	}
	protocols := map[string][]string{protocol.ProtocolWorker: {}, protocol.ProtocolWorkflow: {}}
	if passed("worker") {
		protocols[protocol.ProtocolWorker] = slices.Sorted(slices.Values(r.workerProtocols))
	}
	if passed("serve") {
		protocols[protocol.ProtocolWorkflow] = []string{workflowProtocol}
	}
	return protocol.ConformanceResult{
		SDK: *sdkName, Version: *sdkVersion, StraitCommit: commit, At: time.Now().UTC().Truncate(time.Second),
		Protocols: protocols,
		Passed:    len(r.cases) > 0 && !slices.ContainsFunc(r.cases, func(c protocol.ConformanceCase) bool { return !c.Passed }),
		Cases:     slices.Clone(r.cases),
	}
}

// write writes the result to the file of -result, when it is set.
func (r *report) write(t *testing.T) {
	t.Helper()
	if *sdkResult == "" {
		return
	}
	commit := *sdkCommit
	if commit == "" {
		out, err := exec.CommandContext(context.Background(), "git", "rev-parse", "HEAD").Output()
		commit = cmp.Or(strings.TrimSpace(string(out)), "unknown")
		if err != nil {
			commit = "unknown"
		}
	}
	result := r.result(commit)
	if t.Failed() {
		// A failure between two cases, such as a register that is refused, ends the run before the cases after it, and
		// no case holds it. Such a result must not let a release pass.
		result.Passed = false
		result.Protocols = map[string][]string{protocol.ProtocolWorker: {}, protocol.ProtocolWorkflow: {}}
	}
	data, err := json.MarshalIndent(result, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(*sdkResult, append(data, '\n'), 0o644)) // #nosec G306 -- a result to commit, readable by everyone
	t.Logf("wrote %s", *sdkResult)
}
