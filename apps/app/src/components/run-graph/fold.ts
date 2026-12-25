import type { GraphEdge, GraphModel, GraphNode } from "./model";

const FOLD_PREFIX = "fold:";
/** The steps that stay on each side of a fold, to say what it is between. */
const AROUND = 2;
/** A shorter stretch reads faster than a fold does. */
const FEWEST = 6;

export const isFold = (id: string) => id.startsWith(FOLD_PREFIX);

function foldOf(steps: GraphNode[]): GraphNode {
  const [first] = steps;
  return {
    id: `${FOLD_PREFIX}${first.id}`,
    kind: "fold",
    label: `${steps.length} finished steps`,
    note: "Show them",
    status: "completed",
    reached: true,
    ended: true,
    started_at: first.started_at,
    finished_at: steps.at(-1)?.finished_at,
  };
}

/**
 * Draws each long line of completed steps as one node, so that a run of a hundred steps shows where it stopped. A step
 * with branches stays, and so does the one that a person picked.
 */
export function foldFinished(
  model: GraphModel,
  pickedId: string | undefined
): GraphModel {
  const into = new Map<string, GraphEdge[]>();
  const outOf = new Map<string, GraphEdge[]>();
  for (const edge of model.edges) {
    into.set(edge.target, [...(into.get(edge.target) ?? []), edge]);
    outOf.set(edge.source, [...(outOf.get(edge.source) ?? []), edge]);
  }
  const byId = new Map(model.nodes.map((node) => [node.id, node]));
  const isPlain = (node: GraphNode | undefined): node is GraphNode =>
    node?.step !== undefined &&
    node.status === "completed" &&
    node.id !== pickedId &&
    into.get(node.id)?.length === 1 &&
    outOf.get(node.id)?.length === 1;
  const before = ({ id }: GraphNode) =>
    byId.get(into.get(id)?.[0].source ?? "");
  const after = ({ id }: GraphNode) =>
    byId.get(outOf.get(id)?.[0].target ?? "");

  const foldIds = new Map<string, string>();
  const folds = new Map<string, GraphNode>();
  for (const node of model.nodes) {
    if (!isPlain(node) || isPlain(before(node))) {
      continue;
    }
    const line: GraphNode[] = [];
    for (let next: GraphNode | undefined = node; isPlain(next); ) {
      line.push(next);
      next = after(next);
    }
    const hidden = line.slice(AROUND, -AROUND);
    if (hidden.length < FEWEST) {
      continue;
    }
    const fold = foldOf(hidden);
    folds.set(hidden[0].id, fold);
    for (const { id } of hidden) {
      foldIds.set(id, fold.id);
    }
  }
  if (folds.size === 0) {
    return model;
  }
  return {
    nodes: model.nodes.flatMap((node) =>
      foldIds.has(node.id) ? (folds.get(node.id) ?? []) : node
    ),
    edges: model.edges.flatMap((edge) => {
      const source = foldIds.get(edge.source) ?? edge.source;
      const target = foldIds.get(edge.target) ?? edge.target;
      return source === target
        ? []
        : { id: `${source}>${target}`, source, target };
    }),
  };
}
