package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"
)

// lockReplayRunLimits takes, before the first item of a bulk replay, the run
// limit lock of every workflow the request may start a run of: the workflows of
// its runs and their sub-workflows. A replay holds each such lock until the
// request commits, so every bulk replay takes them in one order: a workflow
// before the sub-workflows it names, as a single start takes them, and then by id
// (specs/bulk-replay). Without a request transaction each replay commits on its
// own and nothing is locked here.
func (s *Server) lockReplayRunLimits(ctx context.Context, runs []*domain.WorkflowRun) error {
	if _, held := store.TxFromContext(ctx); !held {
		return nil
	}
	projectID := projectIDFromContext(ctx)
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	graph := subWorkflowGraph{server: s, scope: scope, nodes: map[string]*subWorkflowNode{}}
	for _, run := range runs {
		if run == nil || run.ProjectID != projectID {
			continue
		}
		node, err := graph.node(ctx, run.WorkflowID)
		if err != nil {
			return err
		}
		// The replay runs the version its run had, which may name other
		// sub-workflows than the workflow does now.
		if node != nil && node.version != run.WorkflowVersion {
			if _, err := graph.children(ctx, run.WorkflowID, run.WorkflowVersion); err != nil {
				return err
			}
		}
	}
	limited := graph.limitedParentsFirst()
	if len(limited) == 0 {
		return nil
	}
	return s.workflowRunStore().LockWorkflowRunLimits(ctx, scope, limited)
}

// subWorkflowGraph is the workflows reached from a set of runs through their
// sub-workflow steps. A node of a workflow that does not exist is nil.
type subWorkflowGraph struct {
	server *Server
	scope  store.ProjectScope
	nodes  map[string]*subWorkflowNode
}

type subWorkflowNode struct {
	version int
	limited bool
	// children are the sub-workflows of the current version.
	children []string
}

func (g *subWorkflowGraph) node(ctx context.Context, workflowID string) (*subWorkflowNode, error) {
	if node, seen := g.nodes[workflowID]; seen {
		return node, nil
	}
	wf, err := g.server.workflowStore().GetWorkflowScoped(ctx, g.scope, workflowID)
	if errors.Is(err, store.ErrWorkflowNotFound) || (err == nil && wf == nil) {
		g.nodes[workflowID] = nil
		return nil, nil //nolint:nilnil // A workflow that is gone has no node.
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow %s: %w", workflowID, err)
	}
	node := &subWorkflowNode{version: wf.Version, limited: wf.MaxConcurrentRuns > 0}
	// Recorded before its children are read, so a cycle ends.
	g.nodes[workflowID] = node
	node.children, err = g.children(ctx, workflowID, wf.Version)
	if err != nil {
		return nil, err
	}
	return node, nil
}

// children reads the sub-workflows of one version and walks them.
func (g *subWorkflowGraph) children(ctx context.Context, workflowID string, version int) ([]string, error) {
	steps, err := g.server.workflowStore().ListStepsByWorkflowVersionScoped(ctx, g.scope, workflowID, version)
	if err != nil {
		return nil, fmt.Errorf("list steps of workflow %s version %d: %w", workflowID, version, err)
	}
	var children []string
	for i := range steps {
		child := steps[i].SubWorkflowID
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

// limitedParentsFirst lists the workflows with a run limit, one before every
// sub-workflow it names. The order of two workflows is the height of their trees
// of sub-workflows and then their ids, so it does not depend on which runs were
// asked for.
func (g *subWorkflowGraph) limitedParentsFirst() []string {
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
