package pipelines

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"
)

// replayLimitStore reads the pipelines a replay may start and locks their run limits.
type replayLimitStore interface {
	GetPipelineScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Pipeline, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
	LockPipelineRunLimits(ctx context.Context, scope store.ProjectScope, pipelineIDs []string) error
}

// lockReplayLimits takes the run limit lock of every pipeline that replays of the runs may start a run of: the
// pipelines of the runs and their sub-pipelines. A bulk replay holds each such lock until it commits, so every bulk
// replay takes them in one order: a pipeline before the sub-pipelines it names, as a single start takes them, and
// then by id (specs/bulk-replay).
func lockReplayLimits(ctx context.Context, db replayLimitStore, scope store.ProjectScope, runs []*domain.PipelineRun) error {
	graph := subPipelineGraph{store: db, scope: scope, nodes: map[string]*subPipelineNode{}}
	for _, run := range runs {
		node, err := graph.node(ctx, run.PipelineID)
		if err != nil {
			return err
		}
		// The replay runs the version its run had, which may name other sub-pipelines than the pipeline does now.
		if node != nil && node.version != run.PipelineVersion {
			if _, err := graph.children(ctx, run.PipelineID, run.PipelineVersion); err != nil {
				return err
			}
		}
	}
	limited := graph.limitedParentsFirst()
	if len(limited) == 0 {
		return nil
	}
	return db.LockPipelineRunLimits(ctx, scope, limited)
}

// subPipelineGraph is the pipelines reached from a set of runs through their
// sub-pipeline steps. A node of a pipeline that does not exist is nil.
type subPipelineGraph struct {
	store replayLimitStore
	scope store.ProjectScope
	nodes map[string]*subPipelineNode
}

type subPipelineNode struct {
	version int
	limited bool
	// children are the sub-pipelines of the current version.
	children []string
}

func (g *subPipelineGraph) node(ctx context.Context, pipelineID string) (*subPipelineNode, error) {
	if node, seen := g.nodes[pipelineID]; seen {
		return node, nil
	}
	wf, err := g.store.GetPipelineScoped(ctx, g.scope, pipelineID)
	if errors.Is(err, store.ErrPipelineNotFound) || (err == nil && wf == nil) {
		g.nodes[pipelineID] = nil
		return nil, nil //nolint:nilnil // A pipeline that is gone has no node.
	}
	if err != nil {
		return nil, fmt.Errorf("get pipeline %s: %w", pipelineID, err)
	}
	node := &subPipelineNode{version: wf.Version, limited: wf.MaxConcurrentRuns > 0}
	// Recorded before its children are read, so a cycle ends.
	g.nodes[pipelineID] = node
	node.children, err = g.children(ctx, pipelineID, wf.Version)
	if err != nil {
		return nil, err
	}
	return node, nil
}

// children reads the sub-pipelines of one version and walks them.
func (g *subPipelineGraph) children(ctx context.Context, pipelineID string, version int) ([]string, error) {
	steps, err := g.store.ListStepsByPipelineVersionScoped(ctx, g.scope, pipelineID, version)
	if err != nil {
		return nil, fmt.Errorf("list steps of pipeline %s version %d: %w", pipelineID, version, err)
	}
	var children []string
	for i := range steps {
		child := steps[i].SubPipelineID
		if child == "" {
			continue
		}
		if _, err := g.node(ctx, child); err != nil {
			return nil, err
		}
		children = append(children, child)
	}
	return children, nil
}

// limitedParentsFirst lists the pipelines with a run limit, one before every
// sub-pipeline it names. The order of two pipelines is the height of their trees
// of sub-pipelines and then their ids, so it does not depend on which runs were
// asked for.
func (g *subPipelineGraph) limitedParentsFirst() []string {
	heights := map[string]int{}
	var height func(id string) int
	height = func(id string) int {
		if h, known := heights[id]; known {
			return h
		}
		// Zero while it is walked, so a cycle ends.
		heights[id] = 0
		h := 0
		if node := g.nodes[id]; node != nil {
			for _, child := range node.children {
				h = max(h, height(child)+1)
			}
		}
		heights[id] = h
		return h
	}
	var limited []string
	for id, node := range g.nodes {
		if node != nil && node.limited {
			limited = append(limited, id)
		}
	}
	// Heights are computed in id order, so that a cycle is cut at the same edge
	// every time.
	slices.Sort(limited)
	for _, id := range limited {
		height(id)
	}
	slices.SortStableFunc(limited, func(a, b string) int { return cmp.Compare(heights[b], heights[a]) })
	return limited
}
