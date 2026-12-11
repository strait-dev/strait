package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
)

// Report is the content of .github/test-timings.json.
type Report struct {
	Suites map[string]Suite `json:"suites"`
}

// Suite is the timing of one test suite, such as unit or integration.
type Suite struct {
	// CPUs is the core count of the machine the times were measured on.
	CPUs     int                `json:"cpus"`
	Packages map[string]Package `json:"packages"`
}

// Package is the timing of one test binary.
type Package struct {
	// Seconds is the wall clock of the test binary. It does not include the
	// build.
	Seconds float64 `json:"seconds"`
	// Tests holds the wall clock of each top-level test that took at least a
	// tenth of a second; the others add nothing to a plan. Parallel tests
	// overlap, so the sum can be larger than Seconds.
	Tests map[string]float64 `json:"tests"`
}

// Set stores the packages of a suite. Without merge they replace the suite, so
// a deleted package leaves the report.
func (r *Report) Set(name string, cpus int, packages map[string]Package, merge bool) {
	if r.Suites == nil {
		r.Suites = make(map[string]Suite)
	}
	all := make(map[string]Package, len(packages))
	if merge {
		maps.Copy(all, r.Suites[name].Packages)
	}
	maps.Copy(all, packages)
	r.Suites[name] = Suite{CPUs: cpus, Packages: all}
}

// event is one line of go test -json.
type event struct {
	Action  string
	Package string
	Test    string
	Elapsed float64
}

// ReadEvents adds the packages of one go test -json stream to packages. A
// failed package and a package with no result are errors: the times of a run
// that stopped early would plan shards that are too small. Lines that are not
// events, such as build output on a merged stream, are skipped.
//
//nolint:cyclop,gocognit,gocyclo // one pass over the event stream
func ReadEvents(r io.Reader, packages map[string]Package) error {
	tests := make(map[string]map[string]float64)
	seen := make(map[string]bool)
	var failed []string

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		var e event
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil || e.Package == "" { //nolint:musttag // the field names are those go test -json writes
			continue
		}
		if _, ok := seen[e.Package]; !ok {
			seen[e.Package] = false
			tests[e.Package] = make(map[string]float64)
		}
		switch {
		case e.Action != "pass" && e.Action != "fail" && e.Action != "skip":
		case e.Test == "":
			seen[e.Package] = true
			switch e.Action {
			case "fail":
				failed = append(failed, e.Package)
			case "pass":
				packages[e.Package] = Package{Seconds: tenths(e.Elapsed), Tests: tests[e.Package]}
			}
		case !strings.Contains(e.Test, "/") && tenths(e.Elapsed) > 0:
			tests[e.Package][e.Test] = tenths(e.Elapsed) //nolint:nilaway // the package's map is created when the package is first seen
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read events: %w", err)
	}
	if len(failed) > 0 {
		return fmt.Errorf("failed packages: %s", strings.Join(failed, ", "))
	}
	for _, name := range slices.Sorted(maps.Keys(seen)) {
		if !seen[name] {
			return fmt.Errorf("package %s has no result: the run did not finish", name)
		}
	}
	return nil
}

func tenths(seconds float64) float64 { return math.Round(seconds*10) / 10 }
