package main

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
)

// unknownSeconds is the cost the plan gives a package with no timing yet.
const unknownSeconds = 30

// Shard is one job of a test matrix.
type Shard struct {
	Name     string   `json:"name"`
	Packages []string `json:"packages"`
	// Run and Skip are the -run and -skip patterns of a part of a split
	// package. The first part skips what the other parts run, so a test with no
	// timing yet runs there.
	Run     string  `json:"run,omitempty"`
	Skip    string  `json:"skip,omitempty"`
	Seconds float64 `json:"seconds"`
}

// Plan splits the packages into shards of at most target seconds. A package
// longer than the target is split by top-level test; the rest are packed
// together. want lists the packages to run, and without it every timed package
// runs. A shard is over the target only when one test is.
func Plan(timed map[string]Package, want []string, target float64) []Shard {
	if len(want) == 0 {
		want = slices.Collect(maps.Keys(timed))
	}
	type whole struct {
		name    string
		seconds float64
	}
	var shards []Shard
	var small []whole
	for _, name := range slices.Sorted(slices.Values(want)) {
		pkg, ok := timed[name]
		switch {
		case !ok:
			small = append(small, whole{name, unknownSeconds})
		case pkg.Seconds > target && len(pkg.Tests) > 1:
			shards = append(shards, split(name, pkg, target)...)
		default:
			small = append(small, whole{name, pkg.Seconds})
		}
	}

	// First fit, longest first.
	slices.SortStableFunc(small, func(a, b whole) int { return cmp.Compare(b.seconds, a.seconds) })
	var groups []Shard
	for _, w := range small {
		i := slices.IndexFunc(groups, func(g Shard) bool { return g.Seconds+w.seconds <= target })
		if i < 0 {
			groups = append(groups, Shard{Name: fmt.Sprintf("group-%d", len(groups)+1)})
			i = len(groups) - 1
		}
		groups[i].Packages = append(groups[i].Packages, w.name)
		groups[i].Seconds = tenths(groups[i].Seconds + w.seconds)
	}
	return append(shards, groups...)
}

// bin is the tests of one part of a split package.
type bin struct {
	tests []string
	sum   float64
}

// split packs the tests of one package into the fewest parts that fit the
// target, longest test first into the emptiest part.
func split(name string, pkg Package, target float64) []Shard {
	var sum float64
	for _, seconds := range pkg.Tests {
		sum += seconds
	}
	// What the binary spends outside its tests, which every part pays again.
	overhead := max(0, pkg.Seconds-sum)
	// Parallel tests overlap: their sum counts the same second more than once.
	scale := 1.0
	if sum > pkg.Seconds {
		scale = pkg.Seconds / sum
	}
	tests := slices.SortedFunc(maps.Keys(pkg.Tests), func(a, b string) int {
		return cmp.Or(cmp.Compare(pkg.Tests[b], pkg.Tests[a]), cmp.Compare(a, b))
	})

	var bins []bin
	for parts := 2; parts <= len(tests); parts++ {
		bins = make([]bin, parts)
		for _, test := range tests {
			emptiest := 0
			for i := range bins {
				if bins[i].sum < bins[emptiest].sum {
					emptiest = i
				}
			}
			bins[emptiest].tests = append(bins[emptiest].tests, test)
			bins[emptiest].sum += pkg.Tests[test]
		}
		longest := slices.MaxFunc(bins, func(a, b bin) int { return cmp.Compare(a.sum, b.sum) })
		// A part that holds one test cannot get shorter.
		if overhead+scale*longest.sum <= target || len(longest.tests) == 1 {
			break
		}
	}

	var elsewhere []string
	for _, b := range bins[1:] {
		elsewhere = append(elsewhere, b.tests...)
	}
	shards := make([]Shard, 0, len(bins))
	for i, b := range bins {
		shard := Shard{
			Name:     fmt.Sprintf("%s-%d", path.Base(name), i+1),
			Packages: []string{name},
			Seconds:  tenths(overhead + scale*b.sum),
		}
		if i == 0 {
			shard.Skip = exactly(elsewhere)
		} else {
			shard.Run = exactly(b.tests)
		}
		shards = append(shards, shard)
	}
	return shards
}

// exactly is a pattern that matches these top-level tests and no other.
func exactly(tests []string) string {
	quoted := make([]string, len(tests))
	for i, test := range slices.Sorted(slices.Values(tests)) {
		quoted[i] = regexp.QuoteMeta(test)
	}
	return "^(" + strings.Join(quoted, "|") + ")$"
}
