package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"time"
)

// The protocols a conformance result names.
const (
	// ProtocolWorker is the worker protocol, the stream of a worker and the gateway.
	ProtocolWorker = "worker"
	// ProtocolWorkflow is the workflow protocol, the calls of serve().
	ProtocolWorkflow = "workflow"
)

// ConformanceResult is what one run of the SDK conformance suite (internal/workers/conformance, TestSDK) wrote:
// the SDK, the server it ran against, the protocol versions it passed every case of, and each case.
type ConformanceResult struct {
	SDK          string    `json:"sdk"`
	Version      string    `json:"version"`
	StraitCommit string    `json:"strait_commit"`
	At           time.Time `json:"at"`
	// Protocols are the versions the SDK passed every case of, under ProtocolWorker and ProtocolWorkflow.
	Protocols map[string][]string `json:"protocols"`
	// Passed is true when every case passed.
	Passed bool              `json:"passed"`
	Cases  []ConformanceCase `json:"cases"`
}

// ConformanceCase is one case of a conformance run.
type ConformanceCase struct {
	// Release is the protocol releases of the server the case ran against.
	Release    string `json:"release"`
	Deployment string `json:"deployment"`
	// Mode is serve or worker.
	Mode   string `json:"mode"`
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
}

var errResultIncomplete = errors.New("a conformance result needs an sdk, a version and a case")

// ErrResultUntested is the error of an SDK release that no committed conformance result passes.
var ErrResultUntested = errors.New("no committed conformance result passes this sdk release")

// ParseConformanceResult reads a result. A result that claims to pass with a failed case is an error.
func ParseConformanceResult(raw []byte) (ConformanceResult, error) {
	var result ConformanceResult
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return ConformanceResult{}, fmt.Errorf("decode conformance result: %w", err)
	}
	if decoder.More() {
		return ConformanceResult{}, errTrailingReleaseData
	}
	if result.SDK == "" || result.Version == "" || len(result.Cases) == 0 {
		return ConformanceResult{}, errResultIncomplete
	}
	allPassed := !slices.ContainsFunc(result.Cases, func(c ConformanceCase) bool { return !c.Passed })
	if result.Passed && !allPassed {
		return ConformanceResult{}, fmt.Errorf("conformance result of %s %s: passed with a failed case", result.SDK, result.Version)
	}
	return result, nil
}

// Proves reports whether the result is a passing run of the SDK release on its worker protocol version.
func (r ConformanceResult) Proves(release SDKRelease) bool {
	return r.Passed && r.SDK == release.SDK && r.Version == release.Version &&
		slices.Contains(r.Protocols[ProtocolWorker], release.Protocol.String())
}

// CheckSDKResults returns an error for every SDK release of the list that no result in dir proves. dir holds
// the committed results, one JSON file each; a file that does not parse is an error too.
func CheckSDKResults(list ReleaseList, dir fs.FS) error {
	files, err := fs.Glob(dir, "*.json")
	if err != nil {
		return fmt.Errorf("list conformance results: %w", err)
	}
	results := make([]ConformanceResult, 0, len(files))
	var problems []error
	for _, file := range files {
		raw, err := fs.ReadFile(dir, file)
		if err != nil {
			return fmt.Errorf("read conformance result: %w", err)
		}
		result, err := ParseConformanceResult(raw)
		if err != nil {
			problems = append(problems, fmt.Errorf("%s: %w", path.Base(file), err))
			continue
		}
		results = append(results, result)
	}
	for _, release := range list.SDKs {
		if !slices.ContainsFunc(results, func(r ConformanceResult) bool { return r.Proves(release) }) {
			problems = append(problems, fmt.Errorf("%w: %s %s on protocol %s", ErrResultUntested, release.SDK, release.Version, release.Protocol))
		}
	}
	return errors.Join(problems...)
}
