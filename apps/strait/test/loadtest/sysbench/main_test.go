package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSelectScenarios(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 all lists every scenario", func(t *testing.T) {
		t.Parallel()

		got, err := selectScenarios("all")

		require.NoError(t, err)
		assert.Len(t, got, len(allScenarios()))
	})

	t.Run("LOAD-033 names pick scenarios in the order given", func(t *testing.T) {
		t.Parallel()

		got, err := selectScenarios("e-slow, a-http-fast")

		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, "e-slow", got[0].Name)
		assert.Equal(t, "a-http-fast", got[1].Name)
	})

	t.Run("LOAD-033 an unknown name is an error", func(t *testing.T) {
		t.Parallel()

		_, err := selectScenarios("nope")

		assert.Error(t, err)
	})

	t.Run("LOAD-033 scenario names are unique", func(t *testing.T) {
		t.Parallel()

		seen := map[string]bool{}
		for _, s := range allScenarios() {
			assert.False(t, seen[s.Name], s.Name)
			seen[s.Name] = true
		}
	})
}

func TestScenarioNamesStateTheirSettings(t *testing.T) {
	t.Parallel()

	for _, s := range allScenarios() {
		if strings.HasSuffix(s.Name, "-pool200") {
			assert.Equal(t, "200", s.Env["DB_MAX_CONNS"], s.Name)
		}
		if strings.Contains(s.Name, "-300") {
			assert.Equal(t, 300, s.Rate, s.Name)
		}
	}
}

func TestOrderAlternatesBinaries(t *testing.T) {
	t.Parallel()

	bins := []namedBinary{{Label: "master"}, {Label: "v2"}}

	t.Run("LOAD-033 neither binary always runs first", func(t *testing.T) {
		t.Parallel()

		first := map[string]int{}
		for round := 1; round <= 2; round++ {
			for idx := range 4 {
				first[order(bins, round, idx)[0].Label]++
			}
		}

		assert.Equal(t, 4, first["master"])
		assert.Equal(t, 4, first["v2"])
	})

	t.Run("LOAD-033 every binary appears once in each order", func(t *testing.T) {
		t.Parallel()

		got := order(bins, 3, 5)

		assert.ElementsMatch(t, bins, got)
	})
}

func TestMergeSettings(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 the later map wins and nil maps are fine", func(t *testing.T) {
		t.Parallel()

		got := mergeSettings(map[string]string{"A": "1", "B": "1"}, nil, map[string]string{"B": "2"})

		assert.Equal(t, map[string]string{"A": "1", "B": "2"}, got)
	})
}

func TestParseBinaries(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 label and path split on the first equals sign", func(t *testing.T) {
		t.Parallel()

		got := parseBinaries([]string{"master=/a/b", "v2=/c=d"})

		assert.Equal(t, []namedBinary{{Label: "master", Path: "/a/b"}, {Label: "v2", Path: "/c=d"}}, got)
	})
}
