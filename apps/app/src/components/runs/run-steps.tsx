import { HugeiconsIcon } from "@hugeicons/react";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@setluca/ui/components/collapsible";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { cn } from "@setluca/ui/utils";
import { type ComponentProps, useEffect, useState } from "react";
import { RelativeTime } from "@/components/common/relative-time";
import { RunLink } from "@/components/runs/run-target";
import type { Run, RunStep } from "@/hooks/api/types";
import { formatBytes, formatMillis } from "@/lib/format";
import {
  BriefcaseIcon,
  ChevronRightIcon,
  ClockIcon,
  LayersIcon,
  PipelineIcon,
  PlayActionIcon,
  RefreshIcon,
  TagIcon,
  ZapIcon,
} from "@/lib/icons";
import { runEnded } from "@/lib/run-status";
import { type StepBar, stepEnded, stepTimeline } from "@/lib/step-timeline";

type Icon = ComponentProps<typeof HugeiconsIcon>["icon"];

/** What the kinds of steps of a workflow are called, and their icons. */
const STEP_KINDS: Record<string, { label: string; icon: Icon }> = {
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
const PIPELINE_STEP = { label: "Job", icon: BriefcaseIcon };

const stepKind = (step: RunStep) =>
  step.workflow
    ? (STEP_KINDS[step.workflow.kind] ?? {
        label: step.workflow.kind,
        icon: PlayActionIcon,
      })
    : PIPELINE_STEP;

/** A saved step that is "running" has failed once and waits for its next try, unless its try has started. */
const shownStatus = (step: RunStep) =>
  step.status === "running" && step.workflow?.next_try_at
    ? "retrying"
    : step.status;

const BAR_COLORS: Record<string, string> = {
  completed: "bg-success",
  failed: "bg-destructive",
  running: "bg-brand",
  retrying: "bg-warning",
  waiting: "bg-warning",
};

const SECOND_MS = 1000;

/** The time, moving once a second while `moving`. Undefined until the page is in the browser. */
function useNow(moving: boolean): number | undefined {
  const [now, setNow] = useState<number>();
  useEffect(() => {
    setNow(Date.now());
    if (!moving) {
      return;
    }
    const timer = setInterval(() => setNow(Date.now()), SECOND_MS);
    return () => clearInterval(timer);
  }, [moving]);
  return now;
}

/** How long a step took, or how long it goes on already. */
function durationText(step: RunStep, now: number | undefined): string {
  if (!step.started_at) {
    return "-";
  }
  const start = new Date(step.started_at).getTime();
  if (step.finished_at) {
    return formatMillis(
      Math.max(new Date(step.finished_at).getTime() - start, 0)
    );
  }
  return stepEnded(step) || now === undefined
    ? "-"
    : formatMillis(Math.max(now - start, 0));
}

/** What a reader has to know of a step besides its status. */
function StepNotes({ step }: { step: RunStep }) {
  const { workflow } = step;
  return (
    <>
      {step.attempt > 1 ? <span>try {step.attempt}</span> : null}
      {workflow?.next_try_at ? (
        <span>
          next try <RelativeTime value={workflow.next_try_at} />
        </span>
      ) : null}
      {workflow?.wait_until ? (
        <span>
          {workflow.kind.startsWith("sleep") ? "wakes" : "times out"}{" "}
          <RelativeTime value={workflow.wait_until} />
        </span>
      ) : null}
      {workflow?.timed_out ? <span>timed out</span> : null}
      {workflow?.branch ? <span>in {workflow.branch}</span> : null}
    </>
  );
}

function Bar({ bar, status }: { bar: StepBar | null; status: string }) {
  return (
    <span
      aria-hidden="true"
      className="relative block h-2 w-full overflow-hidden rounded-full bg-muted"
    >
      {bar ? (
        <span
          className={cn(
            "absolute inset-y-0 min-w-1 rounded-full",
            BAR_COLORS[status] ?? "bg-muted-foreground"
          )}
          data-testid="step-bar"
          style={{
            // Kept inside the track, also for a step of no length at the end.
            left: `min(${bar.left}%, calc(100% - 0.25rem))`,
            width: `${bar.width}%`,
          }}
        />
      ) : null}
    </span>
  );
}

const asText = (value: unknown) =>
  typeof value === "string" ? value : JSON.stringify(value, null, 2);

function StepDetails({ step }: { step: RunStep }) {
  const childRun = step.pipeline?.job_run_id ?? step.workflow?.child_run_id;
  const error = step.error || step.workflow?.error;
  const hasResult = step.output !== undefined && step.output !== null;
  return (
    <div className="flex flex-col gap-4 border-t bg-muted/30 px-3 py-4">
      <DescriptionList orientation="horizontal" size="sm">
        <DescriptionTerm>Kind</DescriptionTerm>
        <DescriptionDetails>{stepKind(step).label}</DescriptionDetails>
        {childRun ? (
          <>
            <DescriptionTerm>Run</DescriptionTerm>
            <DescriptionDetails>
              <RunLink id={childRun} />
            </DescriptionDetails>
          </>
        ) : null}
        <DescriptionTerm>Try</DescriptionTerm>
        <DescriptionDetails className="tabular-nums">
          {step.attempt}
        </DescriptionDetails>
      </DescriptionList>
      {error ? (
        <div className="flex flex-col gap-1.5">
          <h3 className="text-section-title">Error</h3>
          <CodeBlock
            code={asText(error)}
            language="text"
            maxHeight={240}
            wrap
          />
        </div>
      ) : null}
      {step.output_ref ? (
        <p className="text-muted-foreground text-sm">
          The result is {formatBytes(step.output_ref.size)}, too large to show
          here.
        </p>
      ) : null}
      {hasResult ? (
        <div className="flex flex-col gap-1.5">
          <h3 className="text-section-title">Saved result</h3>
          <CodeBlock
            code={JSON.stringify(step.output, null, 2)}
            language="json"
            maxHeight={320}
            wrap
          />
        </div>
      ) : null}
      {error || hasResult || step.output_ref ? null : (
        <p className="text-muted-foreground text-sm">
          This step has no saved result.
        </p>
      )}
    </div>
  );
}

const ROW_GRID =
  "grid grid-cols-[minmax(0,1fr)_6.5rem] items-center gap-x-4 gap-y-2 md:grid-cols-[minmax(0,2fr)_7rem_minmax(0,3fr)_5rem]";

function StepRow({
  step,
  bar,
  now,
}: {
  step: RunStep;
  bar: StepBar | null;
  now: number | undefined;
}) {
  const { label, icon } = stepKind(step);
  const status = shownStatus(step);
  return (
    <Collapsible render={<li />}>
      <CollapsibleTrigger
        className={cn(
          ROW_GRID,
          "group w-full cursor-pointer px-3 py-2.5 text-left outline-none hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
        )}
      >
        <span className="flex min-w-0 items-center gap-2">
          <HugeiconsIcon
            aria-hidden="true"
            className="shrink-0 text-muted-foreground transition-transform group-data-[panel-open]:rotate-90"
            icon={ChevronRightIcon}
            size={14}
          />
          <HugeiconsIcon
            aria-label={label}
            className="shrink-0 text-muted-foreground"
            icon={icon}
            role="img"
            size={16}
          />
          <span className="flex min-w-0 flex-col">
            <span className="truncate font-mono text-sm" title={step.step_ref}>
              {step.step_ref}
            </span>
            <span className="flex flex-wrap gap-x-2 text-muted-foreground text-xs empty:hidden">
              <StepNotes step={step} />
            </span>
          </span>
        </span>
        <span className="justify-self-end md:justify-self-start">
          <StatusBadge status={status} />
        </span>
        <Bar bar={bar} status={status} />
        <span className="text-right text-muted-foreground text-xs tabular-nums">
          {durationText(step, now)}
        </span>
      </CollapsibleTrigger>
      <CollapsibleContent>
        <StepDetails step={step} />
      </CollapsibleContent>
    </Collapsible>
  );
}

type RunStepsProps = {
  run: Pick<Run, "status" | "started_at" | "finished_at">;
  steps: RunStep[];
  /** Whether the run has more steps than `steps`. */
  hasMore?: boolean;
};

/** The steps of a run in the order they started, with a bar for when each one ran. */
export function RunSteps({ run, steps, hasMore = false }: RunStepsProps) {
  const now = useNow(!runEnded(run.status));
  const { rows, totalMs } = stepTimeline(steps, run, now);
  return (
    <section aria-label="Steps" className="flex flex-col gap-2">
      <h2 className="text-section-title">Steps</h2>
      {rows.length === 0 ? (
        <p className="text-muted-foreground text-sm">
          No step of this run has started yet.
        </p>
      ) : (
        <div className="overflow-hidden rounded-lg border">
          <div
            aria-hidden="true"
            className={cn(
              ROW_GRID,
              "hidden border-b px-3 py-2 text-muted-foreground text-xs md:grid"
            )}
          >
            <span>Step</span>
            <span>Status</span>
            <span className="flex justify-between tabular-nums">
              <span>0</span>
              <span>{formatMillis(totalMs / 2)}</span>
              <span>{formatMillis(totalMs)}</span>
            </span>
            <span className="text-right">Duration</span>
          </div>
          <ol className="divide-y">
            {rows.map(({ step, bar }) => (
              <StepRow bar={bar} key={step.id} now={now} step={step} />
            ))}
          </ol>
        </div>
      )}
      {hasMore ? (
        <p className="text-muted-foreground text-sm">
          This run has more steps than the {steps.length} shown here.
        </p>
      ) : null}
    </section>
  );
}
