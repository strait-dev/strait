import type { HugeiconsIcon } from "@hugeicons/react";
import type { ComponentProps } from "react";
import type { Run } from "@/hooks/api/types";
import { capitalize, formatMillis } from "@/lib/format";
import {
  BriefcaseIcon,
  ClockIcon,
  LayersIcon,
  PipelineIcon,
  PlayActionIcon,
  RefreshIcon,
  ResultIcon,
  TagIcon,
  UserIcon,
  ZapIcon,
} from "@/lib/icons";
import { runEnded } from "@/lib/run-status";
import { type GraphModel, type GraphNode, hasFailed } from "./model";

type Icon = ComponentProps<typeof HugeiconsIcon>["icon"];

/** What each kind of node is called, and its icon. */
const KINDS: Record<string, { label: string; icon: Icon }> = {
  trigger: { label: "Trigger", icon: ZapIcon },
  queue: { label: "Queue", icon: LayersIcon },
  earlier_tries: { label: "Earlier attempts", icon: RefreshIcon },
  attempt: { label: "Attempt", icon: PlayActionIcon },
  fold: { label: "Finished steps", icon: LayersIcon },
  result: { label: "Result", icon: ResultIcon },
  between_steps: { label: "Workflow code", icon: PlayActionIcon },
  job: { label: "Job", icon: BriefcaseIcon },
  approval: { label: "Approval", icon: UserIcon },
  sub_pipeline: { label: "Pipeline", icon: PipelineIcon },
  run: { label: "Step", icon: PlayActionIcon },
  sleep: { label: "Sleep", icon: ClockIcon },
  sleep_until: { label: "Sleep", icon: ClockIcon },
  wait_for_event: { label: "Wait for an event", icon: ZapIcon },
  invoke: { label: "Run of another target", icon: BriefcaseIcon },
  select: { label: "First of several waits", icon: PipelineIcon },
  race: { label: "First of several branches", icon: PipelineIcon },
  all: { label: "All of several branches", icon: LayersIcon },
  patched: { label: "Code change check", icon: TagIcon },
  defer: { label: "Cleanup to run later", icon: RefreshIcon },
  cleanup: { label: "Cleanup", icon: RefreshIcon },
};

export const kindOf = (kind: string) =>
  KINDS[kind] ?? {
    label: capitalize(kind.replaceAll("_", " ")),
    icon: PlayActionIcon,
  };

export const isSleep = ({ kind }: GraphNode) => kind.startsWith("sleep");

/** The status of a node in words. A step without a status is one of a definition, which says its kind. */
export function statusText(node: GraphNode): string {
  if (node.note) {
    return node.note;
  }
  if (node.status === undefined) {
    return kindOf(node.kind).label;
  }
  if (!node.reached && node.status !== "skipped") {
    if (node.status === "retrying") {
      return "Waits to retry";
    }
    const ahead = node.kind === "result" ? "Not yet" : "Not started";
    return node.ended ? "Not reached" : ahead;
  }
  if (node.status === "retrying") {
    return "Waits to retry";
  }
  if (node.status === "waiting" && isSleep(node)) {
    return "Sleeping";
  }
  return capitalize(node.status.replaceAll("_", " "));
}

/** How long a node that ended took. Nothing for one that goes on, or whose end is not known. */
export function tookMillis({
  started_at,
  finished_at,
}: Pick<GraphNode, "started_at" | "finished_at">): number | undefined {
  return started_at && finished_at
    ? Math.max(
        new Date(finished_at).getTime() - new Date(started_at).getTime(),
        0
      )
    : undefined;
}

/** When the first work of the run began. `started_at` of a run is that of its last call. */
export function firstStart(run: Run, { nodes }: GraphModel) {
  const starts = [
    run.retrying_since,
    run.started_at,
    ...nodes.flatMap(({ step }) => (step ? [step.started_at] : [])),
  ].filter((at): at is string => Boolean(at));
  return starts.sort((a, b) => Date.parse(a) - Date.parse(b))[0];
}

const PLACES: Record<string, string> = {
  failed: "Failed at",
  dead_letter: "Failed at",
  timed_out: "Timed out at",
  canceled: "Canceled at",
  running: "Running",
  waiting: "Waiting at",
  retrying: "Waiting to retry",
  paused: "Paused at",
};

const WHOLE_RUN: Record<string, string> = {
  scheduled: "Scheduled",
  queued: "Queued",
  running: "Running",
  waiting: "Waiting",
  paused: "Paused",
  completed: "Completed",
  failed: "Failed",
  dead_letter: "Failed",
  timed_out: "Timed out",
  expired: "Expired before it started",
  canceled: "Canceled",
};

const isLive = (run: Run) => !runEnded(run.status);

function attemptHeadline(run: Run, { attempt, status = "" }: GraphNode) {
  const of = run.max_attempts ? ` of ${run.max_attempts}` : "";
  const state =
    status === "retrying" ? "Waiting to retry" : (WHOLE_RUN[status] ?? status);
  return `${state}, attempt ${attempt}${of}`;
}

function stepHeadline(run: Run, { nodes }: GraphModel, step: GraphNode) {
  const place = PLACES[isLive(run) ? (step.status ?? "") : run.status];
  const others = nodes.filter(
    (node) => node.id !== step.id && node.status === step.status && node.step
  ).length;
  const also = isLive(run) && others > 0 ? ` and ${others} more` : "";
  const tries =
    (step.attempt ?? 1) > 1 && hasFailed(step)
      ? ` after ${step.attempt} tries`
      : "";
  return `${place ?? WHOLE_RUN[run.status]} ${step.label}${tries}${also}`;
}

/** Where the run is or ended, in one line. */
export function headlineOf(
  run: Run,
  model: GraphModel,
  focus: GraphNode | undefined
): string {
  if (run.status === "completed") {
    const took = tookMillis({
      started_at: firstStart(run, model),
      finished_at: run.finished_at,
    });
    return took === undefined
      ? "Completed"
      : `Completed in ${formatMillis(took)}`;
  }
  if (focus?.kind === "attempt") {
    return attemptHeadline(run, focus);
  }
  return focus?.step
    ? stepHeadline(run, model, focus)
    : (WHOLE_RUN[run.status] ?? run.status);
}
