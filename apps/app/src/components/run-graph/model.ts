import type {
  Run,
  RunGraph,
  RunStep,
  RunSummary,
  StepRunStatus,
} from "@/hooks/api/types";
import { runEnded, runFailed } from "@/lib/run-status";
import { triggerLabel } from "@/lib/status";
import { type OrderedItem, provenOrder } from "./order";

/** What a node is, which gives it its icon and the words for its kind. */
export type NodeKind =
  | "trigger"
  | "queue"
  | "earlier_tries"
  | "attempt"
  | "result"
  | "between_steps"
  | "job"
  | "approval"
  | "sub_pipeline"
  | (string & {});

export type GraphNode = {
  id: string;
  kind: NodeKind;
  label: string;
  /** A status of a run or of a step, or `retrying`. None for a step of a definition. */
  status?: string;
  /** Whether the run got here. A step that it did not reach is drawn as an outline. */
  reached: boolean;
  /** Whether nothing more happens here. */
  ended: boolean;
  attempt?: number;
  started_at?: string;
  finished_at?: string;
  /** When a failed step runs again. */
  nextTryAt?: string;
  /** When an open sleep ends, or an open wait times out. */
  waitUntil?: string;
  timedOut?: boolean;
  /** The name of the parallel branch it is in. */
  branch?: string;
  error?: string;
  /** What to say in place of the status, for a node that has none worth telling. */
  note?: string;
  childRunId?: string;
  /** The saved step, for its result. */
  step?: RunStep;
};

export type GraphEdge = { id: string; source: string; target: string };

export type GraphModel = { nodes: GraphNode[]; edges: GraphEdge[] };

export const TRIGGER_ID = "run:trigger";
export const RESULT_ID = "run:result";
const BETWEEN_ID = "run:between";
const QUEUE_ID = "run:queue";
const EARLIER_ID = "run:earlier";
const ATTEMPT_ID = "run:attempt";

const OPEN_STATUSES = new Set(["running", "waiting", "retrying", "paused"]);
const FAILED_STATUSES = new Set(["failed", "timed_out", "dead_letter"]);
const NOT_REACHED = new Set(["pending", "skipped", "canceled"]);

export const isOpen = (node: GraphNode) =>
  !node.ended && node.status !== undefined && OPEN_STATUSES.has(node.status);
export const hasFailed = (node: GraphNode) =>
  node.status !== undefined && FAILED_STATUSES.has(node.status);

const edge = (source: string, target: string): GraphEdge => ({
  id: `${source}>${target}`,
  source,
  target,
});

/** The error of a step in words. A step of a workflow saves an object with a type and a message. */
export function errorText(error: unknown): string | undefined {
  if (error === undefined || error === null || error === "") {
    return;
  }
  if (typeof error === "string") {
    return error;
  }
  if (typeof error === "object") {
    const { message, type } = error as { message?: unknown; type?: unknown };
    if (typeof message === "string" && message) {
      return typeof type === "string" && type ? `${type}: ${message}` : message;
    }
  }
  return JSON.stringify(error, null, 2);
}

function stepNode(run: Run, step: RunStep, kind: NodeKind): GraphNode {
  const { workflow } = step;
  // A saved step that is "running" has failed once and waits for its next try.
  let status =
    step.status === "running" && workflow?.next_try_at
      ? "retrying"
      : step.status;
  // A step of a pipeline also "waits" while the steps before it go on. Nothing of it has begun.
  const { deps_completed = 0, deps_required = 0 } = step.pipeline ?? {};
  if (status === "waiting" && deps_completed < deps_required) {
    status = "pending";
  }
  // The end of a run leaves its open steps as they were, yet nothing goes on in them.
  const cutOff = runEnded(run.status) && OPEN_STATUSES.has(status);
  if (cutOff) {
    status = run.status === "timed_out" ? "timed_out" : "canceled";
  }
  return {
    id: step.id,
    kind,
    label: step.step_ref,
    status,
    reached: !NOT_REACHED.has(status) || Boolean(step.started_at),
    ended:
      runEnded(run.status) ||
      Boolean(step.finished_at) ||
      !(OPEN_STATUSES.has(status) || status === "pending"),
    attempt: step.attempt,
    started_at: step.started_at,
    finished_at: step.finished_at ?? (cutOff ? run.finished_at : undefined),
    nextTryAt: cutOff ? undefined : workflow?.next_try_at,
    waitUntil: cutOff ? undefined : workflow?.wait_until,
    timedOut: workflow?.timed_out,
    branch: workflow?.branch ? branchLabel(workflow.branch) : undefined,
    error: errorText(step.error) ?? errorText(workflow?.error),
    childRunId:
      step.pipeline?.job_run_id ?? workflow?.child_run_id ?? undefined,
    step,
  };
}

const triggerNode = (run: RunSummary): GraphNode => ({
  id: TRIGGER_ID,
  kind: "trigger",
  label: "Triggered",
  note: triggerLabel(run.triggered_by),
  status: "completed",
  reached: true,
  ended: true,
  started_at: run.created_at,
  finished_at: run.created_at,
});

const resultNode = (run: RunSummary): GraphNode => ({
  id: RESULT_ID,
  kind: "result",
  label: "Result",
  status: runEnded(run.status) ? run.status : "pending",
  reached: runEnded(run.status),
  ended: runEnded(run.status),
  started_at: run.finished_at,
  finished_at: run.finished_at,
});

/** The ids that no edge enters, or that none leaves. */
const without = (
  nodes: GraphNode[],
  edges: GraphEdge[],
  end: "source" | "target"
) => {
  const taken = new Set(edges.map((item) => item[end]));
  return nodes.filter(({ id }) => !taken.has(id));
};

/** Puts the trigger before the first steps and the result after the last ones. */
function closeGraph(
  nodes: GraphNode[],
  edges: GraphEdge[],
  first: GraphNode,
  last: GraphNode | undefined
): GraphModel {
  if (nodes.length === 0) {
    return last
      ? { nodes: [first, last], edges: [edge(first.id, last.id)] }
      : { nodes: [first], edges: [] };
  }
  const all = [
    ...without(nodes, edges, "target").map(({ id }) => edge(first.id, id)),
    ...edges,
  ];
  if (last) {
    all.push(
      ...without(nodes, edges, "source").map(({ id }) => edge(id, last.id))
    );
  }
  return { nodes: [first, ...nodes, ...(last ? [last] : [])], edges: all };
}

/** The path of a run of a job. The API keeps the times of the last attempt only, so the earlier ones are one node. */
export function jobGraph(run: Run): GraphModel {
  const attempt = run.attempt ?? 1;
  const ended = runEnded(run.status);
  const firstStart = run.retrying_since ?? run.started_at;
  const retrying = attempt > 1 && !run.started_at && !ended;
  const neverStarted = !firstStart;
  const nodes: GraphNode[] = [
    {
      id: QUEUE_ID,
      kind: "queue",
      label: "Queued",
      note: neverStarted ? undefined : "Waited",
      status: neverStarted ? run.status : "completed",
      reached: true,
      ended: !neverStarted || ended,
      started_at: run.created_at,
      finished_at: firstStart ?? run.finished_at,
    },
  ];
  if (attempt > 1) {
    nodes.push({
      id: EARLIER_ID,
      kind: "earlier_tries",
      label: attempt === 2 ? "Attempt 1" : `Attempts 1 to ${attempt - 1}`,
      status: "failed",
      reached: true,
      ended: true,
      started_at: run.retrying_since,
      finished_at: run.started_at,
      // The run keeps one error, that of the last attempt that ended.
      error: retrying ? run.error : undefined,
    });
  }
  // The attempt failed, and it is the run that became a dead letter.
  let status: string = run.status === "dead_letter" ? "failed" : run.status;
  if (neverStarted) {
    status = "pending";
  } else if (retrying) {
    status = "retrying";
  }
  nodes.push({
    id: ATTEMPT_ID,
    kind: "attempt",
    label: `Attempt ${attempt}`,
    status,
    reached: Boolean(run.started_at),
    ended,
    attempt,
    started_at: run.started_at,
    finished_at: run.started_at ? run.finished_at : undefined,
    nextTryAt: retrying ? run.next_retry_at : undefined,
    error: retrying ? undefined : run.error,
  });
  const edges = nodes
    .slice(1)
    .map((node, index) => edge(nodes[index].id, node.id));
  return closeGraph(nodes, edges, triggerNode(run), resultNode(run));
}

/** The graph of the version that the run ran, with what its steps did. */
export function pipelineGraph(
  run: Run,
  graph: RunGraph | undefined,
  steps: readonly RunStep[]
): GraphModel {
  const byRef = new Map(steps.map((step) => [step.step_ref, step]));
  const ids = new Map<string, string>();
  const nodes: GraphNode[] = [];
  for (const item of graph?.nodes ?? []) {
    const step = byRef.get(item.step_ref);
    ids.set(item.step_ref, step?.id ?? item.step_ref);
    nodes.push(
      step
        ? stepNode(run, step, item.type || "job")
        : {
            id: item.step_ref,
            kind: item.type || "job",
            label: item.step_ref,
            status: item.status || "pending",
            reached: false,
            ended: runEnded(run.status),
          }
    );
  }
  const edges = (graph?.nodes ?? []).flatMap((item) =>
    (item.depends_on ?? []).flatMap((ref) => {
      const source = ids.get(ref);
      return source ? [edge(source, ids.get(item.step_ref) as string)] : [];
    })
  );
  return closeGraph(nodes, edges, triggerNode(run), resultNode(run));
}

/** A pipeline as it is defined, which no run has gone through. */
export const definitionGraph = (
  steps: readonly {
    id: string;
    name: string;
    type: string;
    status?: StepRunStatus | string;
    dependencies: string[];
  }[]
): GraphModel => {
  const ids = new Set(steps.map(({ id }) => id));
  return {
    nodes: steps.map(({ id, name, type }) => ({
      id,
      kind: type,
      label: name,
      reached: true,
      ended: false,
    })),
    edges: steps.flatMap(({ id, dependencies }) =>
      dependencies.filter((from) => ids.has(from)).map((from) => edge(from, id))
    ),
  };
};

const ESCAPES: Record<string, string> = { "2F": "/", "3A": ":", "25": "%" };
const ESCAPED = /%(2F|3A|25)/gi;
const unescapeName = (name: string) =>
  name.replace(ESCAPED, (_match, code: string) => ESCAPES[code.toUpperCase()]);

/** The label of the innermost branch of a path such as `orders:0:12/fastest:1:us`. */
function branchLabel(path: string): string {
  const last = path.slice(path.lastIndexOf("/") + 1);
  return unescapeName(last.slice(last.lastIndexOf(":") + 1));
}

const millis = (at: string | undefined) =>
  at ? new Date(at).getTime() : undefined;

/** Part of the graph: the nodes that begin it and those that end it. */
type Part = OrderedItem & { entries: string[]; exits: string[] };

const chain = (parts: Part[], edges: GraphEdge[]) => {
  const { pairs, first, last } = provenOrder(parts);
  for (const [before, after] of pairs) {
    for (const source of before.exits) {
      for (const target of after.entries) {
        edges.push(edge(source, target));
      }
    }
  }
  return {
    entries: first.flatMap(({ entries }) => entries),
    exits: last.flatMap(({ exits }) => exits),
  };
};

/**
 * The steps that the code of a workflow saved. The API does not say which step waited for which, because a workflow
 * has no fixed graph. Two things do prove an order: a step that started after another ended came after it, and the
 * path of a branch names the step that waits for all of its branches. Steps whose times overlap are drawn side by side.
 */
export function workflowGraph(run: Run, steps: readonly RunStep[]): GraphModel {
  const nodes = steps.map((step) =>
    stepNode(run, step, step.workflow?.kind ?? "run")
  );
  const byPath = new Map<string, GraphNode[]>();
  for (const node of nodes) {
    const path = node.step?.workflow?.branch ?? "";
    byPath.set(path, [...(byPath.get(path) ?? []), node]);
  }
  // Also the paths between, whose branches may have saved nothing but another set of branches.
  const paths = new Set<string>();
  for (const path of byPath.keys()) {
    const segments = path.split("/");
    for (let depth = 1; depth <= segments.length; depth++) {
      paths.add(segments.slice(0, depth).join("/"));
    }
  }
  const forks = new Map<string, Map<string, string[]>>();
  for (const path of paths) {
    if (path) {
      const parent = path.slice(0, Math.max(path.lastIndexOf("/"), 0));
      const fork = path.slice(0, path.lastIndexOf(":"));
      const inParent = forks.get(parent) ?? new Map<string, string[]>();
      inParent.set(fork, [...(inParent.get(fork) ?? []), path]);
      forks.set(parent, inParent);
    }
  }
  const edges: GraphEdge[] = [];

  const partsOf = (path: string): Part[] => {
    const inPath = [...(byPath.get(path) ?? [])];
    const parts: Part[] = [];
    for (const [fork, branches] of forks.get(path) ?? []) {
      const own = fork.slice(path ? path.length + 1 : 0);
      const split = own.lastIndexOf(":");
      const joinAt = inPath.findIndex(
        ({ label, step }) =>
          label === unescapeName(own.slice(0, split)) &&
          String(step?.workflow?.counter) === own.slice(split + 1)
      );
      const join = joinAt < 0 ? undefined : inPath.splice(joinAt, 1)[0];
      parts.push(forkPart(branches, join));
    }
    for (const node of inPath) {
      const start = millis(node.started_at);
      const end = millis(node.finished_at) ?? (node.ended ? start : undefined);
      parts.push({ start, end, entries: [node.id], exits: [node.id] });
    }
    return parts;
  };

  const forkPart = (branches: string[], join: GraphNode | undefined): Part => {
    const winner = join?.step?.workflow?.decided_by;
    const inner = branches.map((path) => {
      const parts = partsOf(path);
      return { path, parts, ...chain(parts, edges) };
    });
    const entries = inner.flatMap((branch) => branch.entries);
    const open = inner.flatMap((branch) => branch.exits);
    const starts = inner.flatMap(({ parts }) =>
      parts.flatMap(({ start }) => (start === undefined ? [] : [start]))
    );
    const start = starts.length > 0 ? Math.min(...starts) : undefined;
    if (!join) {
      return { start, end: undefined, entries, exits: open };
    }
    for (const source of open) {
      edges.push(edge(source, join.id));
    }
    // The API gives no end for a step that waited for branches. It ended with the last of them, or with the winner.
    const decided = inner.filter(({ path }) => branchLabel(path) === winner);
    const ends = (decided.length > 0 ? decided : inner).flatMap(({ parts }) =>
      parts.flatMap(({ end }) => (end === undefined ? [] : [end]))
    );
    const end =
      millis(join.finished_at) ??
      (join.ended && ends.length > 0 ? Math.max(...ends) : undefined);
    return { start, end, entries, exits: [join.id] };
  };

  chain(partsOf(""), edges);
  return closeGraph(nodes, edges, triggerNode(run), workflowEnd(run, nodes));
}

/** What comes after the saved steps. A run that goes on shows none while a step is open: more steps may follow it. */
function workflowEnd(run: Run, nodes: GraphNode[]): GraphNode | undefined {
  if (runEnded(run.status)) {
    const result = resultNode(run);
    // An error that no step has is one of the code around the steps.
    const inStep = nodes.some(hasFailed);
    return inStep ? result : { ...result, error: run.error };
  }
  if (nodes.some(isOpen)) {
    return;
  }
  return {
    id: BETWEEN_ID,
    kind: "between_steps",
    label: nodes.length === 0 ? "First step" : "Next step",
    status: run.status,
    reached: true,
    ended: false,
  };
}

export function runGraph(
  run: Run,
  steps: readonly RunStep[],
  graph: RunGraph | undefined
): GraphModel {
  switch (run.kind) {
    case "job":
      return jobGraph(run);
    case "pipeline":
      return pipelineGraph(run, graph, steps);
    default:
      return workflowGraph(run, steps);
  }
}

const latest = (nodes: GraphNode[], at: "started_at" | "finished_at") =>
  nodes.reduce<GraphNode | undefined>(
    (best, node) =>
      best === undefined || (node[at] ?? "") > (best[at] ?? "") ? node : best,
    undefined
  );

/** The steps that wait for branches. When one fails, the reason is in a branch. */
const JOINS = new Set(["all", "race"]);

/** The node to look at first: where the run failed, waits, runs or ended. */
export function focusOf(
  run: Pick<RunSummary, "status">,
  { nodes }: GraphModel
): GraphNode | undefined {
  const steps = nodes.filter(({ id }) => id !== TRIGGER_ID && id !== RESULT_ID);
  const result = nodes.find(({ id }) => id === RESULT_ID);
  const withStatus = (...statuses: string[]) =>
    steps.filter(({ status }) => status && statuses.includes(status));
  if (runFailed(run.status)) {
    const failed = steps.filter(
      (node) => hasFailed(node) && node.kind !== "earlier_tries"
    );
    return (
      latest(
        failed.filter(({ kind }) => !JOINS.has(kind)),
        "finished_at"
      ) ??
      latest(failed, "finished_at") ??
      latest(
        steps.filter(({ status, reached }) => status === "canceled" && reached),
        "started_at"
      ) ??
      result
    );
  }
  if (run.status === "completed") {
    return result;
  }
  if (runEnded(run.status)) {
    return (
      latest(
        withStatus("canceled", "expired").filter(({ reached }) => reached),
        "started_at"
      ) ?? result
    );
  }
  return (
    latest(withStatus("running"), "started_at") ??
    latest(withStatus("retrying", "waiting", "paused"), "started_at") ??
    withStatus("queued", "scheduled")[0] ??
    latest(
      steps.filter(({ reached }) => reached),
      "started_at"
    ) ??
    nodes[0]
  );
}
