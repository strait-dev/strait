package workflows

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"strait/internal/store"
)

// The most a project may set its limits to (limits.json, steps_max and branches_max).
const (
	MaxRunSteps    = 10_000
	MaxRunBranches = 1000
)

// RunLimits are the limits a project sets for its workflow runs. The deadline of a cleanup run is a setting too, but
// the database sets it when it creates that run.
type RunLimits struct {
	// Steps is the most rows of one journal.
	Steps int
	// Branches is the most branches of one all, race or select.
	Branches int
}

// DefaultRunLimits are the limits of a project that set none.
func DefaultRunLimits() RunLimits {
	return RunLimits{Steps: DefaultMaxSteps, Branches: DefaultMaxBranches}
}

// within returns the limits with a default for one that is not set, and none above what Strait allows.
func (l RunLimits) within() RunLimits {
	steps, branches := l.Steps, l.Branches
	if steps <= 0 {
		steps = DefaultMaxSteps
	}
	if branches <= 0 {
		branches = DefaultMaxBranches
	}
	return RunLimits{Steps: min(steps, MaxRunSteps), Branches: min(branches, MaxRunBranches)}
}

// RunLimitsReader reads the limits of a project from its settings. A zero field is a limit the project did not set.
type RunLimitsReader interface {
	WorkflowRunLimits(ctx context.Context, scope store.ProjectScope) (RunLimits, error)
}

const (
	// runLimitsFresh is how long a project's limits are used before they are read again.
	runLimitsFresh     = 10 * time.Second
	runLimitsCacheSize = 4096
)

// LimitsCache keeps the limits of projects for the calls and the saves of this process. A changed setting is used
// within runLimitsFresh. A nil cache gives every project the defaults.
type LimitsCache struct {
	reader RunLimitsReader
	now    func() time.Time

	mu        sync.Mutex
	byProject map[string]cachedLimits
}

type cachedLimits struct {
	limits RunLimits
	read   time.Time
}

// NewLimitsCache returns a cache over reader. The engine and the saver may share it.
func NewLimitsCache(reader RunLimitsReader) *LimitsCache {
	return &LimitsCache{reader: reader, now: time.Now, byProject: make(map[string]cachedLimits)}
}

// of returns the limits of the project. Limits read before are used on while the settings cannot be read. A project
// never read gives the error: a default in place of a higher limit would end its long runs for good.
func (c *LimitsCache) of(ctx context.Context, scope store.ProjectScope) (RunLimits, error) {
	if c == nil {
		return DefaultRunLimits(), nil
	}
	project, now := scope.ProjectID(), c.now()
	c.mu.Lock()
	known, ok := c.byProject[project]
	c.mu.Unlock()
	if ok && now.Sub(known.read) < runLimitsFresh {
		return known.limits, nil
	}
	limits, err := c.reader.WorkflowRunLimits(ctx, scope)
	if err != nil {
		if !ok || ctx.Err() != nil {
			return RunLimits{}, fmt.Errorf("read the run limits of the project: %w", err)
		}
		slog.WarnContext(ctx, "workflows: the limits of a project could not be read again, the last ones stay", "project_id", project, "error", err)
		limits = known.limits
	}
	limits = limits.within()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !ok && len(c.byProject) >= runLimitsCacheSize {
		clear(c.byProject)
	}
	c.byProject[project] = cachedLimits{limits: limits, read: now}
	return limits, nil
}

// BranchCounter counts the branches of groups in the journal of a run.
type BranchCounter interface {
	// CountWorkflowBranches returns, for each group of the run, how many of its branches have a row in the journal,
	// without the branches named in paths. A group is the branch path up to its label ("pages:0:"), and a path is
	// the group and the label.
	CountWorkflowBranches(ctx context.Context, scope store.ProjectScope, runID string, groups, paths []string) ([]int, error)
}

var errNoBranchCounter = errors.New("the store of the saver cannot count branches")

// SetLimits sets where the saver reads the limits of a project. Without it every project has the defaults. The store
// of the saver must be a BranchCounter.
func (s *Saver) SetLimits(limits *LimitsCache) error {
	if _, ok := s.db.(BranchCounter); !ok {
		return errNoBranchCounter
	}
	s.limits = limits
	return nil
}

// checkBranches refuses a save that brings a group over the branch limit of the project, whatever the group is. The
// client refuses such a group before it runs, so this holds a client that does not. It reads before the save, so
// saves sent at the same moment may each pass it: a group ends over the limit by at most the steps in flight, and
// the next save in it is refused. The step limit has no such room.
func (s *Saver) checkBranches(ctx context.Context, caller Caller, req *SaveRequest) error {
	groups, paths, selects := branchesOfSave(req)
	if len(groups) == 0 && !selects {
		return nil
	}
	scope, err := store.NewProjectScope(caller.ProjectID)
	if err != nil {
		return err
	}
	limits, err := s.limits.of(ctx, scope)
	if err != nil {
		return err
	}
	if selects {
		if err := checkSelects(req, limits.Branches); err != nil {
			return err
		}
	}
	if len(groups) == 0 {
		return nil
	}
	return s.checkGroups(ctx, scope, caller.RunID, groups, paths, limits.Branches)
}

// checkGroups holds each group to most branches: those of the journal and those the save adds.
func (s *Saver) checkGroups(ctx context.Context, scope store.ProjectScope, runID string, groups, paths []string, most int) error {
	counter, ok := s.db.(BranchCounter)
	if !ok {
		return nil
	}
	saved, err := counter.CountWorkflowBranches(ctx, scope, runID, groups, paths)
	if err != nil {
		return fmt.Errorf("count workflow branches: %w", err)
	}
	for i, group := range groups {
		asked := 0
		for _, path := range paths {
			if groupOfPath(path) == group {
				asked++
			}
		}
		if saved[i]+asked > most {
			return refuse(CodeBadRequest, "steps", fmt.Sprintf("the group %s has more than %d branches", strings.TrimSuffix(group, ":"), most))
		}
	}
	return nil
}

// checkSelects holds each select of a save to the limit of the project. Its shape was checked before.
func checkSelects(req *SaveRequest, most int) error {
	for i := range req.Steps {
		if req.Steps[i].Branches == nil {
			continue
		}
		field := fmt.Sprintf("steps[%d].branches", i)
		branches, refusal := selectBranches(req.Steps[i].Branches, field)
		if refusal != nil {
			return refusal
		}
		if len(branches) > most {
			return refuse(CodeBadRequest, field, fmt.Sprintf("a select has 1 to %d branches", most))
		}
	}
	return nil
}

// branchesOfSave returns the groups the steps of a save are in, at every depth, and the branches of those groups.
func branchesOfSave(req *SaveRequest) (groups, paths []string, selects bool) {
	for i := range req.Steps {
		selects = selects || req.Steps[i].Branches != nil
		branch := req.Steps[i].Branch
		for end := 0; end < len(branch); end++ {
			if next := strings.IndexByte(branch[end:], '/'); next >= 0 {
				end += next
			} else {
				end = len(branch)
			}
			paths = append(paths, branch[:end])
			groups = append(groups, groupOfPath(branch[:end]))
		}
	}
	slices.Sort(groups)
	slices.Sort(paths)
	return slices.Compact(groups), slices.Compact(paths), selects
}

// groupOfPath is a branch path without its last label.
func groupOfPath(path string) string { return path[:strings.LastIndexByte(path, ':')+1] }
