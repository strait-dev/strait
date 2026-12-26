package workflows

import (
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A program is the code of one branch: steps and groups in order. A group runs its programs as branches, each
// labeled by its place, and its branch goes on when all of them ended, as step.all does.
type program []op

type op struct {
	step     string
	group    string
	branches []program
}

// programOf builds a program from fuzz bytes. Names repeat on purpose: two steps of one name in one branch, and
// two groups of one name in one branch, are where a wrong counter shows.
func programOf(data []byte, depth int) program {
	var p program
	for len(data) > 0 && len(p) < 6 {
		b := data[0]
		data = data[1:]
		switch {
		case b%4 == 3 && depth < 2:
			n := 1 + int(b/4)%3
			branches := make([]program, n)
			for i := range branches {
				branches[i] = programOf(data, depth+1)
				if len(data) > 0 {
					data = data[1:]
				}
			}
			p = append(p, op{group: "g", branches: branches})
		case b%2 == 0:
			p = append(p, op{step: "fetch"})
		default:
			p = append(p, op{step: "save"})
		}
	}
	return p
}

// branchRun is one branch under way: its path, its code, and its counters of names and of groups.
type branchRun struct {
	path     string
	code     program
	next     int
	steps    map[string]int
	groups   map[string]int
	children []*branchRun
}

// runKeys runs the program with branches taking turns in the order of seed, as a call does when steps end in any
// order, and returns the key of each step by where it is in the code.
func runKeys(t *testing.T, code program, seed uint64) map[string]uuid.UUID {
	t.Helper()
	random := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	keys := make(map[string]uuid.UUID)
	root := &branchRun{code: code, steps: map[string]int{}, groups: map[string]int{}}
	live := []*branchRun{root}
	for len(live) > 0 {
		// A branch that waits for its group does not take a turn.
		var ready []*branchRun
		for _, b := range live {
			if len(b.children) == 0 {
				ready = append(ready, b)
			}
		}
		b := ready[random.IntN(len(ready))]
		if b.next == len(b.code) {
			live = removeBranch(live, b)
			continue
		}
		o := b.code[b.next]
		place := b.path + "#" + strconv.Itoa(b.next)
		b.next++
		if o.step != "" {
			keys[place] = domain.StepKey(b.path, o.step, b.steps[o.step])
			b.steps[o.step]++
			continue
		}
		counter := b.groups[o.group]
		b.groups[o.group]++
		for i, code := range o.branches {
			child := &branchRun{
				path: ChildBranch(b.path, o.group, counter, strconv.Itoa(i)), code: code,
				steps: map[string]int{}, groups: map[string]int{},
			}
			b.children = append(b.children, child)
			live = append(live, child)
		}
	}
	return keys
}

func removeBranch(live []*branchRun, done *branchRun) []*branchRun {
	out := live[:0]
	for _, b := range live {
		if b != done {
			out = append(out, b)
		}
		for i, c := range b.children {
			if c == done {
				b.children = append(b.children[:i], b.children[i+1:]...)
				break
			}
		}
	}
	return out
}

// FuzzBranchKeys holds the promises of specs/workflowkeys: every step gets the same key in every call, whatever
// order its branches ran in (KeyStable), and two steps never share a key (NoClash).
func FuzzBranchKeys(f *testing.F) {
	f.Add([]byte{3, 0, 0, 1, 7, 0, 2}, uint64(1), uint64(2))
	f.Add([]byte{0, 7, 0, 0, 3, 0, 3, 1}, uint64(7), uint64(9))
	f.Add([]byte{11, 3, 0, 3, 1, 3, 0, 0, 1}, uint64(3), uint64(4))
	f.Fuzz(func(t *testing.T, data []byte, first, second uint64) {
		code := programOf(data, 0)
		keys := runKeys(t, code, first)
		again := runKeys(t, code, second)
		require.Equal(t, keys, again, "WFL-137 a step has the same key in every call")
		seen := make(map[uuid.UUID]string, len(keys))
		for place, key := range keys {
			other, clash := seen[key]
			require.False(t, clash, "WFL-137 %s and %s share a key", place, other)
			seen[key] = place
		}
	})
}
