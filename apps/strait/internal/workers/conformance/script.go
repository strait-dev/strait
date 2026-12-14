package conformance

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"

	"strait/internal/workers/protocol"
)

//go:embed sessions
var embedded embed.FS

// Sessions are the scripts of every protocol release, one directory for each version.
func Sessions() fs.FS {
	sub, err := fs.Sub(embedded, "sessions")
	if err != nil {
		panic("conformance: " + err.Error()) // The directory is part of the build.
	}
	return sub
}

// Side is who sends a message.
type Side string

const (
	// SideWorker is the worker under test.
	SideWorker Side = "worker"
	// SideServer is the gateway.
	SideServer Side = "server"
)

const (
	// kindClose is the step in which the worker ends its side of the stream.
	kindClose = "close"
	// kindReconnect is the step in which the worker opens another stream. Every later step is on that one.
	kindReconnect = "reconnect"
	// kindDrain is the step in which the worker says that it shuts down.
	kindDrain = "drain"
)

// Step is one message of a session.
type Step struct {
	From Side
	// Kind is the name of the message in the protocol, such as task_result, or close or reconnect.
	Kind string
	// Fields are the fields of the message. See README.md for the placeholders.
	Fields map[string]any
	// Repeats marks a message the worker sends any number of times once it has
	// registered, and at least once at this place.
	Repeats bool
}

func (s Step) String() string { return string(s.From) + " " + s.Kind }

// Script is one session: what to set up, the messages in order, and how it leaves
// the server.
type Script struct {
	// Name is the file name without its extension.
	Name string
	// Version is the protocol version the worker states.
	Version protocol.Version

	// Job holds the fields of the job the session runs, beyond its name and queue.
	Job map[string]any
	// Answers are what the worker's handler returns, one for each attempt.
	Answers []Answer
	Steps   []Step
	// Run and Worker are fields of the run and of the worker in the REST API once
	// the session has ended.
	Run, Worker map[string]any
}

// Answer is what a handler returns for one attempt. It is the payload of the run, so
// that a worker in any language reads it.
type Answer struct {
	// Error fails the attempt when it is set.
	Error string `json:"error,omitempty"`
	// NonRetryable says of an attempt with an error that another one cannot help.
	NonRetryable bool `json:"non_retryable,omitempty"`
	// Output is the result of an attempt without an error.
	Output json.RawMessage `json:"output,omitempty"`
}

var (
	errNoSessions   = errors.New("a supported protocol version has no sessions")
	errBadStep      = errors.New("a step is one message of the worker or of the server")
	errRepeatedStep = errors.New("a session has this step once at most")
	errNoAssignment = errors.New("a session needs a task_assignment and has to end with the worker's close")
)

// Scripts returns the sessions of every version the release list supports, the newest
// version first. A supported version without sessions is an error, so a release
// cannot leave the suite behind. The sessions of any other version are left out.
func Scripts(sessions fs.FS, releases protocol.Releases) ([]*Script, error) {
	var scripts []*Script
	for _, version := range releases.Supported() {
		files, err := fs.Glob(sessions, path.Join(version.String(), "*.json"))
		if err != nil {
			return nil, fmt.Errorf("list the sessions of %s: %w", version, err)
		}
		if len(files) == 0 {
			return nil, fmt.Errorf("%w: %s", errNoSessions, version)
		}
		for _, file := range files {
			raw, err := fs.ReadFile(sessions, file)
			if err != nil {
				return nil, fmt.Errorf("read session: %w", err)
			}
			script, err := parseScript(raw)
			if err != nil {
				return nil, fmt.Errorf("session %s: %w", file, err)
			}
			script.Name, script.Version = strings.TrimSuffix(path.Base(file), ".json"), version
			scripts = append(scripts, script)
		}
	}
	return scripts, nil
}

func parseScript(raw []byte) (*Script, error) {
	var file struct {
		Description string         `json:"description"`
		Job         map[string]any `json:"job"`
		Answers     []Answer       `json:"answers"`
		Steps       []struct {
			Worker  map[string]map[string]any `json:"worker"`
			Server  map[string]map[string]any `json:"server"`
			Repeats bool                      `json:"repeats"`
		} `json:"steps"`
		Run    map[string]any `json:"run"`
		Worker map[string]any `json:"worker"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	script := &Script{Job: file.Job, Answers: file.Answers, Run: file.Run, Worker: file.Worker}
	for i, s := range file.Steps {
		if len(s.Worker)+len(s.Server) != 1 {
			return nil, fmt.Errorf("step %d: %w", i+1, errBadStep)
		}
		for kind, fields := range s.Worker {
			script.Steps = append(script.Steps, Step{From: SideWorker, Kind: kind, Fields: fields, Repeats: s.Repeats})
		}
		for kind, fields := range s.Server {
			script.Steps = append(script.Steps, Step{From: SideServer, Kind: kind, Fields: fields, Repeats: s.Repeats})
		}
	}
	for _, kind := range []string{kindReconnect, kindDrain} {
		if first := script.next(0, SideWorker, kind); first >= 0 && script.next(first+1, SideWorker, kind) >= 0 {
			return nil, fmt.Errorf("%w: %s", errRepeatedStep, kind)
		}
	}
	if script.next(0, SideServer, "task_assignment") < 0 || len(script.Steps)-1 != script.next(0, SideWorker, kindClose) {
		return nil, errNoAssignment
	}
	return script, nil
}

// next returns the index of the first such step from index at on, or -1.
func (s *Script) next(at int, from Side, kind string) int {
	for i := at; i < len(s.Steps); i++ {
		if s.Steps[i].From == from && s.Steps[i].Kind == kind {
			return i
		}
	}
	return -1
}

// canceled reports whether the server stops the nth call before its result, which is the step at result.
func (s *Script) canceled(attempt, result int) bool {
	assigned := -1
	for range attempt {
		if assigned = s.next(assigned+1, SideServer, "task_assignment"); assigned < 0 {
			return false
		}
	}
	stop := s.next(assigned, SideServer, "cancel_task")
	return stop >= 0 && stop < result
}
