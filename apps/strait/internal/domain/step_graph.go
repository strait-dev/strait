package domain

import (
	"errors"
	"fmt"
	"slices"
)

// OrderByDependency lists the items 0 to n-1 with each after the items that dependencies returns for it,
// and otherwise in their own order. An item that is in a circle, or waits for one, is left out. circle is
// the first circle found, where each item depends on the next and the last on the first, or nil.
func OrderByDependency(n int, dependencies func(item int) []int) (order, circle []int) {
	const (
		unseen = iota
		open
		placed
		stuck
	)
	state := make([]uint8, n)
	order = make([]int, 0, n)
	var path []int
	var visit func(item int) bool
	visit = func(item int) bool {
		switch state[item] {
		case placed:
			return true
		case stuck:
			return false
		case open:
			if circle == nil {
				circle = slices.Clone(path[slices.Index(path, item):])
			}
			return false
		}
		state[item] = open
		path = append(path, item)
		free := true
		for _, dependency := range dependencies(item) {
			if !visit(dependency) {
				free = false
			}
		}
		path = path[:len(path)-1]
		if !free {
			state[item] = stuck
			return false
		}
		state[item] = placed
		order = append(order, item)
		return true
	}
	for item := range n {
		visit(item)
	}
	return order, circle
}

// StepGraphError reports a step that keeps a list of steps from being a graph a run can walk.
type StepGraphError struct {
	// Step is the position of the step, and Field its step_ref or depends_on.
	Step  int    `json:"step"`
	Field string `json:"field"`
	// Reason says what is wrong with the field and repeats no value.
	Reason string `json:"reason"`
	// Circle is the positions of the steps that wait for each other, or nil.
	Circle []int `json:"circle,omitempty"`
	// Message names the steps by their refs, for the caller that sent them.
	Message string `json:"message"`
}

func (e *StepGraphError) Error() string { return e.Message }

// ErrorTag implements TaggedError.
func (e *StepGraphError) ErrorTag() string { return "StepGraphInvalid" }

// ErrorKind implements TaggedError.
func (e *StepGraphError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *StepGraphError) MarshalJSON() ([]byte, error) {
	type fields StepGraphError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *StepGraphError) UnmarshalJSON(data []byte) error {
	type fields StepGraphError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "step", "field", "reason", "message")
}

const (
	fieldStepRef   = "step_ref"
	fieldDependsOn = "depends_on"
)

// CheckStepGraph checks that every step has a ref of its own, waits only for other steps of the list, and
// is in no circle. The error is a *StepGraphError.
func CheckStepGraph(steps []PipelineStep) error {
	index, ordered, err := indexStepRefs(steps)
	if err != nil {
		return err
	}
	// A list with every dependency before the step that names it has no unknown step and no circle.
	if ordered {
		return nil
	}
	dependencies := make([][]int, len(steps))
	for i := range steps {
		dependencies[i] = make([]int, len(steps[i].DependsOn))
		for at, dependency := range steps[i].DependsOn {
			found, ok := index[dependency]
			if !ok {
				return &StepGraphError{
					Step: i, Field: fieldDependsOn, Reason: "names a step the pipeline does not have",
					Message: fmt.Sprintf("step %q depends on unknown step %q", steps[i].StepRef, dependency),
				}
			}
			dependencies[i][at] = found
		}
	}
	order, circle := OrderByDependency(len(steps), func(i int) []int { return dependencies[i] })
	if circle == nil {
		return nil
	}
	return &StepGraphError{
		Step: circle[0], Field: fieldDependsOn, Reason: "makes a circle of steps", Circle: circle,
		Message: fmt.Sprintf("cycle detected involving steps: %v", refsOutside(steps, order)),
	}
}

// indexStepRefs maps each ref to its position and reports whether the list names every dependency before
// the step that waits for it.
func indexStepRefs(steps []PipelineStep) (index map[string]int, ordered bool, err error) {
	index = make(map[string]int, len(steps))
	ordered = true
	for i := range steps {
		ref := steps[i].StepRef
		if ref == "" {
			return nil, false, &StepGraphError{Step: i, Field: fieldStepRef, Reason: "is required", Message: "each step requires step_ref"}
		}
		if _, taken := index[ref]; taken {
			return nil, false, &StepGraphError{
				Step: i, Field: fieldStepRef, Reason: "is already used by another step",
				Message: fmt.Sprintf("duplicate step_ref: %q", ref),
			}
		}
		for _, dependency := range steps[i].DependsOn {
			if err := checkDependency(i, ref, dependency); err != nil {
				return nil, false, err
			}
			if _, known := index[dependency]; !known {
				ordered = false
			}
		}
		index[ref] = i
	}
	return index, ordered, nil
}

func checkDependency(step int, ref, dependency string) error {
	switch dependency {
	case "":
		return &StepGraphError{
			Step: step, Field: fieldDependsOn, Reason: "cannot contain empty values",
			Message: fmt.Sprintf("step %q: depends_on cannot contain empty values", ref),
		}
	case ref:
		return &StepGraphError{
			Step: step, Field: fieldDependsOn, Reason: "names the step itself",
			Message: fmt.Sprintf("step %q depends on itself", ref),
		}
	}
	return nil
}

// refsOutside lists, sorted, the refs of the steps that order leaves out.
func refsOutside(steps []PipelineStep, order []int) []string {
	listed := make([]bool, len(steps))
	for _, i := range order {
		listed[i] = true
	}
	var refs []string
	for i := range steps {
		if !listed[i] {
			refs = append(refs, steps[i].StepRef)
		}
	}
	slices.Sort(refs)
	return refs
}

// IsStepCircle reports whether err refuses steps that wait for each other.
func IsStepCircle(err error) bool {
	graph, ok := errors.AsType[*StepGraphError](err)
	return ok && graph.Circle != nil
}
