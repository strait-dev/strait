//go:build crash

package crashpoint

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

var (
	loadOnce sync.Once
	points   map[Point]float64
)

// Hit kills the current process with SIGKILL when STRAIT_CRASHPOINTS names
// this point and a random draw falls under its probability. A bad spec ends
// the process with exit code 2 on the first Hit, so a typo never silently
// turns the kills off.
func Hit(name Point) {
	loadOnce.Do(load)
	p, ok := points[name]
	if !ok || p <= 0 {
		return
	}
	if p < 1 && rand.Float64() >= p { //nolint:gosec // kill timing needs no cryptographic randomness
		return
	}
	_, _ = os.Stderr.WriteString(HitMarker + string(name) + "\n")
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		// A process that cannot signal itself still has to die here, or the run
		// would continue past the point it was meant to stop at. 137 is the
		// status a shell reports for SIGKILL.
		os.Exit(137) //nolint:mnd // the status a shell reports for SIGKILL
	}
	// SIGKILL cannot be caught; block so no more code on the run path runs
	// while the kernel tears the process down.
	select {}
}

func load() {
	parsed, err := Parse(os.Getenv(EnvVar))
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "invalid %s: %v\n", EnvVar, err)
		os.Exit(2)
	}
	points = parsed
}

// Parse reads a kill point spec: a comma-separated list of name=probability
// entries. A bare name means probability 1, and the name * sets every point.
// A later entry overrides an earlier one, so "*=0.01,worker.after_claim=0.5"
// raises one point above the rest. Unknown names and probabilities outside
// [0, 1] are errors.
//
//nolint:gocognit // one parser of the kill point spec
func Parse(spec string) (map[Point]float64, error) {
	out := make(map[Point]float64)
	known := Names()
	for entry := range strings.SplitSeq(spec, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		rawName, rawProb, hasProb := strings.Cut(entry, "=")
		name := Point(strings.TrimSpace(rawName))
		prob := 1.0
		if hasProb {
			v, err := strconv.ParseFloat(strings.TrimSpace(rawProb), 64)
			if err != nil {
				return nil, fmt.Errorf("kill point %q: probability %q is not a number", name, rawProb)
			}
			if v < 0 || v > 1 {
				return nil, fmt.Errorf("kill point %q: probability %v is outside [0, 1]", name, v)
			}
			prob = v
		}
		if name == "*" {
			for _, n := range known {
				out[n] = prob
			}
			continue
		}
		if !slices.Contains(known, name) {
			return nil, fmt.Errorf("unknown kill point %q", name)
		}
		out[name] = prob
	}
	return out, nil
}
