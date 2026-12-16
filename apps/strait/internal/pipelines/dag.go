package pipelines

import (
	"cmp"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// This file is the step graph: every reader of depends_on orders and walks steps here.

// ErrNoSteps refuses a pipeline with no steps: there is nothing for a run of it to do.
var ErrNoSteps = errors.New("pipeline must have at least one step")

// stepGraph is the dependency graph of a list of steps, by position in the list. A dependency
// listed twice is one edge, and a dependency that no step has is no edge.
type stepGraph struct {
	steps      []domain.PipelineStep
	index      map[string]int // position of the first step with each ref
	childStart []int          // offset of each step's dependents in childList, len(steps)+1
	childList  []int          // direct dependents of each step, in list order
	waits      []int          // how many steps each step depends on
	unknown    []bool         // the step names a dependency that no step has
}

// children returns the direct dependents of step i, in list order.
func (g *stepGraph) children(i int) []int {
	return g.childList[g.childStart[i]:g.childStart[i+1]]
}

//nolint:gocognit,gocyclo,cyclop,maintidx // the two counting passes build one flat adjacency array
func newStepGraph(steps []domain.PipelineStep) *stepGraph {
	n := len(steps)
	g := &stepGraph{
		steps:      steps,
		index:      make(map[string]int, n),
		childStart: make([]int, n+1),
		waits:      make([]int, n),
		unknown:    make([]bool, n),
	}
	for i := range steps {
		if _, ok := g.index[steps[i].StepRef]; !ok {
			g.index[steps[i].StepRef] = i
		}
	}
	counts := make([]int, n)
	lastChild := make([]int, n)
	for i := range lastChild {
		lastChild[i] = -1
	}
	// Count each step's distinct dependents first, so the edges live in one
	// flat array instead of a slice allocation per step.
	for i := range steps {
		for _, ref := range steps[i].DependsOn {
			dep, ok := g.index[ref]
			if !ok {
				g.unknown[i] = true
				continue
			}
			if lastChild[dep] == i {
				continue
			}
			lastChild[dep] = i
			counts[dep]++
			g.waits[i]++
		}
	}
	total := 0
	for i := range counts {
		g.childStart[i] = total
		total += counts[i]
	}
	g.childStart[n] = total
	g.childList = make([]int, total)
	for i := range counts {
		counts[i] = g.childStart[i]
		lastChild[i] = -1
	}
	for i := range steps {
		for _, ref := range steps[i].DependsOn {
			dep, ok := g.index[ref]
			if !ok || lastChild[dep] == i {
				continue
			}
			lastChild[dep] = i
			g.childList[counts[dep]] = i
			counts[dep]++
		}
	}
	return g
}

// walk is Kahn's algorithm over waits, which it consumes. Steps that become ready together
// queue by ref; with smallestFirst the whole queue is kept by ref. Steps on a cycle, behind
// one, or still waiting are left out.
func (g *stepGraph) walk(waits []int, smallestFirst bool) []int {
	byRef := func(a, b int) int { return cmp.Compare(g.steps[a].StepRef, g.steps[b].StepRef) }
	order := make([]int, 0, len(g.steps))
	for i, n := range waits {
		if n == 0 {
			order = append(order, i)
		}
	}
	slices.SortFunc(order, byRef)
	for head := 0; head < len(order); head++ {
		added := len(order)
		for _, child := range g.children(order[head]) {
			waits[child]--
			if waits[child] == 0 {
				order = append(order, child)
			}
		}
		if added == len(order) {
			continue
		}
		if smallestFirst {
			added = head + 1
		}
		slices.SortFunc(order[added:], byRef)
	}
	return order
}

// blockedWaits counts an unknown dependency as one that is never met.
func (g *stepGraph) blockedWaits() []int {
	waits := slices.Clone(g.waits)
	for i, unknown := range g.unknown {
		if unknown {
			waits[i]++
		}
	}
	return waits
}

// topoOrder lists the positions breadth first: roots, then what they unblock.
func (g *stepGraph) topoOrder() []int {
	return g.walk(g.blockedWaits(), false)
}

// listedAfterDependencies reports that every step comes after the steps it depends on.
func (g *stepGraph) listedAfterDependencies() bool {
	for i := range g.steps {
		for _, ref := range g.steps[i].DependsOn {
			if dep, ok := g.index[ref]; !ok || dep >= i {
				return false
			}
		}
	}
	return true
}

// Acyclic reports that every step can become ready: no cycle and no unknown dependency.
func Acyclic(steps []domain.PipelineStep) bool {
	return len(newStepGraph(steps).topoOrder()) == len(steps)
}

// PlanOrder lists the step refs as the engine starts them one at a time: the smallest ready ref
// next. Steps that cannot be ordered keep the order of the list.
func PlanOrder(steps []domain.PipelineStep) []string {
	g := newStepGraph(steps)
	order := g.walk(g.blockedWaits(), true)
	refs := make([]string, len(steps))
	for i := range steps {
		if len(order) == len(steps) {
			refs[i] = steps[order[i]].StepRef
		} else {
			refs[i] = steps[i].StepRef
		}
	}
	return refs
}

// DependencyOrder lists the positions of steps, each after the dependencies that are in the list.
// A dependency that no step has is ignored.
func DependencyOrder(steps []domain.PipelineStep) []int {
	if order, ok := dependencyOrderIfListed(steps); ok {
		return order
	}
	g := newStepGraph(steps)
	return g.walk(slices.Clone(g.waits), false)
}

// dependencyOrderIfListed returns the list's own order when every dependency
// names an earlier step. Other inputs, including unknown refs and cycles, need
// the graph walk; duplicate refs with dependencies also fall back to it.
//
//nolint:gocognit // the listed-order fast path checks refs and dependency order in one pass.
func dependencyOrderIfListed(steps []domain.PipelineStep) ([]int, bool) {
	if len(steps) == 0 {
		return []int{}, true
	}
	hasDependencies := false
	for i := range steps {
		if len(steps[i].DependsOn) > 0 {
			hasDependencies = true
			break
		}
	}
	if hasDependencies {
		index := newStepRefTable(steps)
		for i := range steps {
			for _, dep := range steps[i].DependsOn {
				if _, ok := index.find(dep); !ok {
					return nil, false
				}
			}
			if !index.addFirst(i) {
				return nil, false
			}
		}
	}
	order := make([]int, len(steps))
	for i := range order {
		order[i] = i
	}
	return order, true
}

const stepRefTableMinSlots = 8

// stepRefTable maps a step ref to its first position without the map
// allocation and hashing overhead of a full graph build.
type stepRefTable struct {
	steps []domain.PipelineStep
	slots []int
	seed  maphash.Seed
}

func newStepRefTable(steps []domain.PipelineStep) *stepRefTable {
	slots := stepRefTableMinSlots
	for slots < len(steps)+len(steps)/2 {
		slots *= 2
	}
	return &stepRefTable{
		steps: steps,
		slots: make([]int, slots),
		seed:  maphash.MakeSeed(),
	}
}

func (t *stepRefTable) find(ref string) (int, bool) {
	mask := uint64(len(t.slots) - 1) //nolint:gosec // slots is at least one and fits the mask
	for pos := maphash.String(t.seed, ref) & mask; ; pos = (pos + 1) & mask {
		entry := t.slots[pos]
		if entry == 0 {
			return 0, false
		}
		idx := entry - 1
		if t.steps[idx].StepRef == ref {
			return idx, true
		}
	}
}

// addFirst inserts idx and reports false when its ref is already present.
func (t *stepRefTable) addFirst(idx int) bool {
	ref := t.steps[idx].StepRef
	mask := uint64(len(t.slots) - 1) //nolint:gosec // slots is at least one and fits the mask
	for pos := maphash.String(t.seed, ref) & mask; ; pos = (pos + 1) & mask {
		entry := t.slots[pos]
		if entry == 0 {
			t.slots[pos] = idx + 1
			return true
		}
		if t.steps[entry-1].StepRef == ref {
			return false
		}
	}
}

// Roots lists, sorted, the refs of the steps that depend on nothing.
func Roots(steps []domain.PipelineStep) []string {
	roots := make([]string, 0)
	for i := range steps {
		if len(steps[i].DependsOn) == 0 {
			roots = append(roots, steps[i].StepRef)
		}
	}
	slices.Sort(roots)
	return roots
}

// Adjacency maps every step ref to the sorted refs that depend on it. A dependency listed twice
// is two edges, as the definition spells it.
func Adjacency(steps []domain.PipelineStep) map[string][]string {
	adjacency := make(map[string][]string, len(steps))
	for i := range steps {
		adjacency[steps[i].StepRef] = []string{}
	}
	for i := range steps {
		for _, dep := range steps[i].DependsOn {
			adjacency[dep] = append(adjacency[dep], steps[i].StepRef)
		}
	}
	for _, dependents := range adjacency {
		slices.Sort(dependents)
	}
	return adjacency
}

// dependentsByRef maps each ref to the steps that depend on it directly, in list order.
func dependentsByRef(steps []domain.PipelineStep) map[string][]string {
	dependents := make(map[string][]string, len(steps))
	for i := range steps {
		for _, dependency := range lo.Uniq(steps[i].DependsOn) {
			dependents[dependency] = append(dependents[dependency], steps[i].StepRef)
		}
	}
	return dependents
}

// descendants lists every ref downstream of ref, nearest first.
func descendants(dependents map[string][]string, ref string) []string {
	queue := slices.Clone(dependents[ref])
	if len(queue) == 0 {
		return nil
	}
	size := max(len(queue), len(dependents))
	seen := make(map[string]struct{}, size)
	refs := make([]string, 0, size)
	for head := 0; head < len(queue); head++ {
		next := queue[head]
		if _, ok := seen[next]; ok {
			continue
		}
		seen[next] = struct{}{}
		refs = append(refs, next)
		queue = append(queue, dependents[next]...)
	}
	return refs
}

// ValidateDAG validates that pipeline steps form a valid directed acyclic graph.
// It checks for:
// - At least one step
// - No duplicate step_refs
// - No self-dependencies
// - All depends_on references exist in the step set
// - No cycle.
func ValidateDAG(steps []domain.PipelineStep) error {
	if len(steps) == 0 {
		return ErrNoSteps
	}

	listed, ordered, err := listStepRefs(steps)
	if err != nil {
		return err
	}
	// A definition that lists every dependency first has no unknown step and no cycle.
	if ordered {
		return nil
	}

	if err := checkKnownDependencies(steps, listed); err != nil {
		return err
	}
	return checkNoCycle(steps)
}

// listStepRefs returns the refs of the steps and reports whether every
// dependency is listed before the step that names it. It refuses a ref listed
// twice and a step that depends on itself.
func listStepRefs(steps []domain.PipelineStep) (listed map[string]struct{}, ordered bool, err error) {
	listed = make(map[string]struct{}, len(steps))
	ordered = true
	for i := range steps {
		s := &steps[i]
		if _, exists := listed[s.StepRef]; exists {
			return nil, false, fmt.Errorf("duplicate step_ref: %q", s.StepRef)
		}
		for _, dep := range s.DependsOn {
			if dep == s.StepRef {
				return nil, false, fmt.Errorf("step %q depends on itself", s.StepRef)
			}
			if _, exists := listed[dep]; !exists {
				ordered = false
			}
		}
		listed[s.StepRef] = struct{}{}
	}
	return listed, ordered, nil
}

func checkKnownDependencies(steps []domain.PipelineStep, listed map[string]struct{}) error {
	for i := range steps {
		s := &steps[i]
		for _, dep := range s.DependsOn {
			if _, exists := listed[dep]; !exists {
				return fmt.Errorf("step %q depends on unknown step %q", s.StepRef, dep)
			}
		}
	}
	return nil
}

func checkNoCycle(steps []domain.PipelineStep) error {
	order := newStepGraph(steps).topoOrder()
	if len(order) == len(steps) {
		return nil
	}
	cyclic := lo.Map(steps, func(s domain.PipelineStep, _ int) string { return s.StepRef })
	for _, i := range order {
		cyclic[i] = ""
	}
	cyclic = lo.Compact(cyclic)
	slices.Sort(cyclic)
	return fmt.Errorf("cycle detected involving steps: %v", cyclic)
}
