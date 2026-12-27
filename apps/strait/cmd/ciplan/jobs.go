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

// integrationSuite names the integration suite as a job, a suite and a build tag.
const integrationSuite = "integration"

// specsJob checks every TLA+ model of specs/. It takes about 40 minutes of work in
// two shards, so it runs only when a label or a full run asks for it.
const specsJob = "specs"

// The matrices the called workflows write out. A test counts the jobs of those
// files against these.
const (
	e2eShards    = 2
	specsShards  = 2
	vegetaShards = 4
	cacheFlavors = 5
)

// runners names the jobs a run of this plan starts.
func (p Plan) runners() ([]string, error) {
	names := []string{planJob, gateCheck}
	for _, job := range slices.Sorted(maps.Keys(p.Run)) {
		if !p.Run[job] {
			continue
		}
		legs, err := p.legs(job)
		if err != nil {
			return nil, err
		}
		names = append(names, legs...)
	}
	return names, nil
}

// legs names the jobs one planned job starts, one per matrix leg.
//
//nolint:cyclop,gocyclo // a flat switch with one case per job of ci.yml
func (p Plan) legs(job string) ([]string, error) {
	switch job {
	case "static", "unit":
		return []string{job}, nil
	case specsJob:
		return numberedLegs(specsJob, specsShards), nil
	case "go-lint":
		return []string{"golangci-lint", "build and vet"}, nil
	case "go-security":
		return []string{"security"}, nil
	case "go-changed":
		return []string{"changed"}, nil
	case integrationSuite:
		return shardLegs(job, p.Integration)
	case "integration-race":
		return shardLegs(job, p.IntegrationRace)
	case "e2e":
		return numberedLegs("e2e", e2eShards), nil
	case "crash":
		legs := make([]string, 0, len(p.Crash.Jobs))
		for _, number := range p.Crash.Jobs {
			legs = append(legs, fmt.Sprintf("crash (%d)", number))
		}
		return legs, nil
	case "load":
		return append(numberedLegs("vegeta", vegetaShards), "capacity"), nil
	case "fuzz":
		legs := make([]string, 0, len(p.Fuzz))
		for _, s := range p.Fuzz {
			legs = append(legs, s.Name)
		}
		return legs, nil
	case "cache":
		return numberedLegs("cache", cacheFlavors), nil
	default:
		// A job nobody counts could take a run over the budget unseen.
		return nil, fmt.Errorf("no job count for %q: add it to runners", job)
	}
}

// numberedLegs names count legs of a matrix whose legs are numbered from 1.
func numberedLegs(name string, count int) []string {
	legs := make([]string, count)
	for i := range legs {
		legs[i] = fmt.Sprintf("%s (%d)", name, i+1)
	}
	return legs
}

// shardLegs names one leg per shard of a testtimings matrix.
func shardLegs(name string, raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var matrix []struct {
		Name string `json:"name"`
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
