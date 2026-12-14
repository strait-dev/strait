package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The process modes a topology names. The harness names the modes of today's binary; processModes
// says what each one is called in a binary that predates it.
const (
	modeAll     = "all"
	modeAPI     = "api"
	modeEngine  = "engine"
	modeGateway = "gateway"
)

// processModes are the modes a topology may start, each with the older name a binary that refuses
// it knows the same work by. Before the split into four modes an engine was called worker, and the
// api process held the worker streams that a gateway holds now.
var processModes = map[string]string{
	modeAll:     "",
	modeAPI:     "",
	modeEngine:  "worker",
	modeGateway: modeAPI,
}

// topologyPart is how many processes of one mode a server has.
type topologyPart struct {
	Mode  string
	Count int
}

// topology is the processes one server under test is made of, all from one binary.
type topology []topologyPart

func (t topology) String() string {
	parts := make([]string, len(t))
	for i, p := range t {
		parts[i] = p.Mode + "=" + strconv.Itoa(p.Count)
	}
	return strings.Join(parts, ",")
}

// singleProcess is the topology of a server that is one process.
var singleProcess = topology{{Mode: modeAll, Count: 1}}

// parseTopology reads a list such as api=1,engine=3,gateway=1. Something has to serve the API and
// something has to run the jobs, or no scenario can finish.
func parseTopology(list string) (topology, error) {
	var t topology
	has := map[string]bool{}
	for part := range strings.SplitSeq(list, ",") {
		mode, text, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("topology part %q is not mode=count", part)
		}
		if _, known := processModes[mode]; !known {
			return nil, fmt.Errorf("topology mode %q is not api, engine, gateway or all", mode)
		}
		count, err := strconv.Atoi(text)
		if err != nil || count < 1 {
			return nil, fmt.Errorf("topology count %q of %s is not a positive number", text, mode)
		}
		if has[mode] {
			return nil, fmt.Errorf("topology names %s twice", mode)
		}
		has[mode] = true
		t = append(t, topologyPart{Mode: mode, Count: count})
	}
	if !has[modeAll] && !has[modeAPI] {
		return nil, errors.New("topology has no api or all process to serve the API")
	}
	if !has[modeAll] && !has[modeEngine] {
		return nil, errors.New("topology has no engine or all process to run jobs")
	}
	return t, nil
}

// modes lists the mode of every process in start order. One that serves the API comes first, because
// it is the one that applies the migrations.
func (t topology) modes() []string {
	var first, rest []string
	for _, p := range t {
		for range p.Count {
			if len(first) == 0 && (p.Mode == modeAll || p.Mode == modeAPI) {
				first = append(first, p.Mode)
				continue
			}
			rest = append(rest, p.Mode)
		}
	}
	return append(first, rest...)
}
