package main

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
)

// unknownSeconds is the cost the plan gives a package with no timing yet.
const unknownSeconds = 30

// Shard is one job of a test matrix.
type Shard struct {
	Name     string   `json:"name"`
	Packages []string `json:"packages"`
	// Seconds is the wall clock the tests of the shard are expected to take.
	Seconds float64 `json:"seconds"`
}

// Plan packs the packages into at most count shards, each running parallel
// packages at once. The count is fixed, so that the number of CI jobs never
// follows the timings. want lists the packages to run, and without it every
// timed package runs.
func Plan(timed map[string]Package, want []string, count, parallel int) []Shard {
	if len(want) == 0 {
		want = slices.Collect(maps.Keys(timed))
	}
	seconds := make(map[string]float64, len(want))
	for _, name := range want {
		seconds[name] = unknownSeconds
		if pkg, ok := timed[name]; ok {
			seconds[name] = pkg.Seconds
		}
	}
	longestFirst := slices.SortedFunc(maps.Keys(seconds), func(a, b string) int {
		return cmp.Or(cmp.Compare(seconds[b], seconds[a]), cmp.Compare(a, b))
	})

	count = min(count, len(longestFirst))
	shards := make([]Shard, count)
	sums := make([]float64, count)
	longest := make([]float64, count)
	for i := range shards {
		shards[i].Name = fmt.Sprintf("group-%d", i+1)
	}
	for _, name := range longestFirst {
		emptiest := 0
		for i := range sums {
			if sums[i] < sums[emptiest] {
				emptiest = i
			}
		}
		shards[emptiest].Packages = append(shards[emptiest].Packages, name)
		sums[emptiest] += seconds[name]
		longest[emptiest] = max(longest[emptiest], seconds[name])
	}
	for i := range shards {
		// A shard ends no sooner than its longest package.
		shards[i].Seconds = tenths(max(longest[i], sums[i]/float64(parallel)))
	}
	return shards
}
