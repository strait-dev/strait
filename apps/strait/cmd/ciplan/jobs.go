package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

// maxJobs is the most jobs one run of ci.yml may start, counting every matrix
// leg of the workflows it calls, the plan job and ci-gate.
const maxJobs = 30

// The matrices the called workflows write out. A test counts the jobs of those
// files against these.
const (
	e2eShards    = 2
	vegetaShards = 4
	cacheFlavors = 4
)

// runners names the jobs a run of this plan starts.
func (p Plan) runners() ([]string, error) {
	names := []string{planJob, gateCheck}
	numbered := func(name string, count int) []string {
		legs := make([]string, count)
		for i := range legs {
			legs[i] = fmt.Sprintf("%s (%d)", name, i+1)
		}
		return legs
	}
	shards := func(name string, raw json.RawMessage) ([]string, error) {
		var matrix []struct {
			Name string `json:"name"`
		}
		if len(raw) == 0 {
			return nil, nil
		}
		if err := json.Unmarshal(raw, &matrix); err != nil {
			return nil, fmt.Errorf("%s shards: %w", name, err)
		}
		legs := make([]string, len(matrix))
		for i, s := range matrix {
			legs[i] = fmt.Sprintf("%s (%s)", name, s.Name)
		}
		return legs, nil
	}
	for _, job := range slices.Sorted(maps.Keys(p.Run)) {
		if !p.Run[job] {
			continue
		}
		var legs []string
		var err error
		switch job {
		case "static", "unit":
			legs = []string{job}
		case "go-lint":
			legs = []string{"golangci-lint", "build and vet"}
		case "go-security":
			legs = []string{"security"}
		case "go-changed":
			legs = []string{"changed"}
		case "integration":
			legs, err = shards(job, p.Integration)
		case "integration-race":
			legs, err = shards(job, p.IntegrationRace)
		case "e2e":
			legs = numbered("e2e", e2eShards)
		case "crash":
			for _, number := range p.Crash.Jobs {
				legs = append(legs, fmt.Sprintf("crash (%d)", number))
			}
		case "load":
			legs = append(numbered("vegeta", vegetaShards), "capacity")
		case "fuzz":
			for _, s := range p.Fuzz {
				legs = append(legs, s.Name)
			}
		case "cache":
			legs = numbered("cache", cacheFlavors)
		default:
			// A job nobody counts could take a run over the budget unseen.
			return nil, fmt.Errorf("no job count for %q: add it to runners", job)
		}
		if err != nil {
			return nil, err
		}
		names = append(names, legs...)
	}
	return names, nil
}

// withinBudget fails a plan that would start more than maxJobs jobs.
func (p Plan) withinBudget() error {
	names, err := p.runners()
	if err != nil {
		return err
	}
	if len(names) > maxJobs {
		return fmt.Errorf("the plan starts %d jobs, more than %d: %v", len(names), maxJobs, names)
	}
	return nil
}

// crashJobs reads the job numbers of the crash shard list that a run starts.
func crashJobs(path string, nightly bool) ([]int, error) {
	var shards []struct {
		Name    string `json:"name"`
		Job     int    `json:"job"`
		Nightly bool   `json:"nightly"`
	}
	if err := readJSON(path, &shards); err != nil {
		return nil, err
	}
	numbers := make(map[int]bool)
	for _, s := range shards {
		if s.Job < 1 {
			return nil, fmt.Errorf("crash shard %s has no job number", s.Name)
		}
		if !s.Nightly || nightly {
			numbers[s.Job] = true
		}
	}
	return slices.Sorted(maps.Keys(numbers)), nil
}
