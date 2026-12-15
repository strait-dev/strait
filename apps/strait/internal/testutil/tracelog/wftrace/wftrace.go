// Package wftrace records what a test saw a workflow run do: the moves of the
// run, its journal rows and its waits, one line for each step, in the JSON
// lines that everystate conform reads. A recorder can also write each line to a
// file as it records it, so a crash test whose process is killed keeps every
// line it wrote, and the process that checks it goes on from there.
package wftrace

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"sync"

	"strait/internal/testutil/tracelog"
)

// Vars are the names the model gives to the state of the run, its journal and
// its waits. An empty name takes the name of the workflow models in specs/:
// run, journal and wait.
type Vars struct {
	Run     string
	Journal string
	Waits   string
}

func (v Vars) withDefaults() Vars {
	if v.Run == "" {
		v.Run = "run"
	}
	if v.Journal == "" {
		v.Journal = "journal"
	}
	if v.Waits == "" {
		v.Waits = "wait"
	}
	return v
}

// Change is one change of the state that a line records.
type Change struct {
	apply func(Vars, tracelog.State)
}

// Run sets the state of the run.
func Run(state string) Change {
	return Change{apply: func(v Vars, s tracelog.State) { s[v.Run] = state }}
}

// Step sets the journal row of a step. The key is the step as the model names
// it, such as "1" for the first step: a JSON object matches a function of the
// model whatever the type of its keys.
func Step(key string, value any) Change {
	return Change{apply: func(v Vars, s tracelog.State) { setKey(s, v.Journal, key, value) }}
}

// Wait sets one wait, in a model where the waits are a function. Set records a
// model with one wait.
func Wait(key string, value any) Change {
	return Change{apply: func(v Vars, s tracelog.State) { setKey(s, v.Waits, key, value) }}
}

// Set sets any other variable of the model.
func Set(name string, value any) Change {
	return Change{apply: func(_ Vars, s tracelog.State) { s[name] = value }}
}

// SetKey sets one key of any other variable of the model that is a function.
func SetKey(name, key string, value any) Change {
	return Change{apply: func(_ Vars, s tracelog.State) { setKey(s, name, key, value) }}
}

// setKey replaces the map of the variable with a copy that has the key: the
// lines recorded before keep the map they had.
func setKey(s tracelog.State, name, key string, value any) {
	old, _ := s[name].(map[string]any)
	m := maps.Clone(old)
	if m == nil {
		m = make(map[string]any, 1)
	}
	m[key] = value
	s[name] = m
}

// Recorder keeps the state of one run in the names of a model and records a
// line for each step. It is safe for concurrent use: lines are in the order the
// calls to Record and See took the recorder.
type Recorder struct {
	mu    sync.Mutex
	vars  Vars
	state tracelog.State
	log   tracelog.Log
	out   *os.File
}

// line is one line of the trace, in the format of tracelog.
type line struct {
	Action string         `json:"action,omitempty"`
	Params []any          `json:"params,omitempty"`
	State  tracelog.State `json:"state,omitempty"`
}

// New starts a recorder in memory. Its first line is the state the model starts
// from, made of the changes given.
func New(vars Vars, start ...Change) *Recorder {
	r := &Recorder{vars: vars.withDefaults(), state: tracelog.State{}}
	// A recorder without a file cannot fail to write.
	_ = r.See(start...)
	return r
}

// Create starts a recorder that also writes each line to a new file at path.
func Create(path string, vars Vars, start ...Change) (*Recorder, error) {
	out, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create the trace: %w", err)
	}
	r := &Recorder{vars: vars.withDefaults(), state: tracelog.State{}, out: out}
	if err := r.See(start...); err != nil {
		return nil, errors.Join(err, out.Close())
	}
	return r, nil
}

// Resume reads the lines another recorder wrote to path, perhaps in a process
// that was killed, and goes on from the state of the last one. A last line
// without its end was cut by the kill: it is dropped, and the file cut back.
func Resume(path string, vars Vars) (*Recorder, error) {
	out, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("open the trace: %w", err)
	}
	r := &Recorder{vars: vars.withDefaults(), state: tracelog.State{}, out: out}
	if err := r.load(); err != nil {
		return nil, errors.Join(err, out.Close())
	}
	return r, nil
}

// Record records one step of the code: the action of the model, its
// arguments, and the changes it made.
func (r *Recorder) Record(action string, params []any, changes ...Change) error {
	if action == "" {
		return errors.New("a step needs the action of the model")
	}
	return r.record(action, params, changes)
}

// See records the state without a step: after a call that must change nothing,
// or after steps of several processes whose order the test does not know.
func (r *Recorder) See(changes ...Change) error {
	return r.record("", nil, changes)
}

// Log is the recorded run, for tracelog.Conform.
func (r *Recorder) Log() *tracelog.Log {
	return &r.log
}

// Close closes the file of the recorder, if it has one.
func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.out == nil {
		return nil
	}
	err := r.out.Close()
	r.out = nil
	if err != nil {
		return fmt.Errorf("close the trace: %w", err)
	}
	return nil
}

func (r *Recorder) load() error {
	body, err := io.ReadAll(r.out)
	if err != nil {
		return fmt.Errorf("read the trace: %w", err)
	}
	whole := bytes.LastIndexByte(body, '\n') + 1
	if whole < len(body) {
		if err := r.out.Truncate(int64(whole)); err != nil {
			return fmt.Errorf("cut the last line of the trace: %w", err)
		}
	}
	if _, err := r.out.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("go to the end of the trace: %w", err)
	}
	scanner := bufio.NewScanner(bytes.NewReader(body[:whole]))
	scanner.Buffer(nil, len(body)+1)
	for n := 1; scanner.Scan(); n++ {
		dec := json.NewDecoder(bytes.NewReader(scanner.Bytes()))
		dec.UseNumber()
		var l line
		if err := dec.Decode(&l); err != nil {
			return fmt.Errorf("line %d of the trace: %w", n, err)
		}
		if l.State == nil {
			l.State = tracelog.State{}
		}
		r.state = l.State
		r.append(l)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read the trace: %w", err)
	}
	return nil
}

func (r *Recorder) record(action string, params []any, changes []Change) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := maps.Clone(r.state)
	for _, c := range changes {
		c.apply(r.vars, state)
	}
	l := line{Action: action, Params: slices.Clone(params), State: state}
	if r.out != nil {
		b, err := json.Marshal(l)
		if err != nil {
			return fmt.Errorf("encode the line: %w", err)
		}
		// One write for each line. A process killed after it keeps the line, since
		// the kernel has it; a test does not need it to survive a crash of the host.
		if _, err := r.out.Write(append(b, '\n')); err != nil {
			return fmt.Errorf("write the line: %w", err)
		}
	}
	r.state = state
	r.append(l)
	return nil
}

func (r *Recorder) append(l line) {
	if l.Action == "" {
		r.log.See(l.State)
		return
	}
	// The step has run already: Do only records it.
	_ = r.log.Do(l.Action, func() (tracelog.State, error) { return l.State, nil }, l.Params...)
}
