package workflows

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"strait/internal/domain"
)

// Branch paths of step.all, step.race and step.select (protocol.md, section 4; specs/workflowkeys).
//
// A step inside parallel parts has a branch path: one segment for each group around it, joined by "/", each
// <group name>:<counter of the group>:<label>. The counter of a group counts the groups with that name in one
// branch, and the label is the item (its index in a list, its key in an object), never the order in which the
// branches started or ended. So a branch runs its own code in order, its counters do not depend on its neighbors,
// and a step gets the same key in every call (KeyStable); two groups with one name in one branch have different
// counters, so their branches never share a key (NoClash).

// branchEscaper writes a name or a label inside a branch path. % goes first, so a % of the code is always %25.
var (
	branchEscaper   = strings.NewReplacer("%", "%25", "/", "%2F", ":", "%3A")
	branchUnescaper = strings.NewReplacer("%2F", "/", "%3A", ":", "%25", "%")
)

// EscapeBranchPart returns a group name or a label as a branch path holds it.
func EscapeBranchPart(text string) string { return branchEscaper.Replace(text) }

// UnescapeBranchPart returns a group name or a label of a branch path as the code wrote it.
func UnescapeBranchPart(text string) string { return branchUnescaper.Replace(text) }

// ChildBranch returns the path of the branch label of the group name, the counter-th group with that name in the
// branch parent.
func ChildBranch(parent, group string, counter int, label string) string {
	segment := EscapeBranchPart(group) + ":" + strconv.Itoa(counter) + ":" + EscapeBranchPart(label)
	if parent == "" {
		return segment
	}
	return parent + "/" + segment
}

// BranchGroup is one group around a step: the group of name Name and counter Counter in the branch Parent, and
// the label of the branch inside it.
type BranchGroup struct {
	Parent  string
	Name    string
	Counter int
	Label   string
}

// Key is the key of the row that decides the group: a race, a failed all, or a select.
func (g BranchGroup) Key() uuid.UUID { return domain.StepKey(g.Parent, g.Name, g.Counter) }

// BranchGroups returns the groups around a step of the branch path, from the outermost in. A path that
// checkBranch refuses is an error.
func BranchGroups(path string) ([]BranchGroup, error) {
	if path == "" {
		return nil, nil
	}
	if err := checkBranch(path); err != nil {
		return nil, err
	}
	segments := strings.Split(path, "/")
	groups := make([]BranchGroup, 0, len(segments))
	parent := ""
	for _, segment := range segments {
		parts := strings.Split(segment, ":")
		counter, err := strconv.Atoi(parts[1])
		if err != nil {
			return nil, fmt.Errorf("the counter of a group: %w", err)
		}
		groups = append(groups, BranchGroup{
			Parent: parent, Name: UnescapeBranchPart(parts[0]), Counter: counter, Label: UnescapeBranchPart(parts[2]),
		})
		if parent == "" {
			parent = segment
		} else {
			parent += "/" + segment
		}
	}
	return groups, nil
}

// checkBranchStep holds decided_by to the rows that decide a group: a race and a failed all must name the branch,
// and no other step may. The winner of a race or the failure of a failFast all is a step of its own, saved before
// the code sees it (specs/workflowselect, OneWinner; specs/workflowall, OneOutcome), so a row without its branch
// would leave a replay with no winner to go on with.
func checkBranchStep(step *StepWrite, field string) *ProtocolError {
	switch domain.StepType(step.Type) {
	case domain.StepTypeRace, domain.StepTypeAll:
		if step.DecidedBy == "" {
			return refuse(CodeBadRequest, field+".decided_by", "the row that decides a group names its branch")
		}
		if step.Retry != nil {
			return refuse(CodeBadRequest, field+".retry", "the row that decides a group is not tried again")
		}
	case domain.StepTypeSelect:
		// Strait decides a select, and the client names no winner.
		if step.DecidedBy != "" {
			return refuse(CodeBadRequest, field+".decided_by", "Strait decides a select")
		}
	default:
		if step.DecidedBy != "" {
			return refuse(CodeBadRequest, field+".decided_by", "only a race, an all or a select is decided")
		}
	}
	return nil
}
