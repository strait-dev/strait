import { HugeiconsIcon } from "@hugeicons/react";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { ExecutionTraceBar } from "@setluca/ui/components/execution-trace-bar";
import { Fragment, type ReactNode } from "react";
import { RelativeTime } from "@/components/common/relative-time";
import { RunValue } from "@/components/dashboard/run-value";
import { RunLink } from "@/components/runs/run-target";
import type { ExecutionTrace, Run } from "@/hooks/api/types";
import { formatBytes, formatMillis } from "@/lib/format";
import { FAILURE_REASON_LABELS, triggerLabel } from "@/lib/status";
import { Took } from "./elapsed";
import { type GraphModel, type GraphNode, isOpen } from "./model";
import { StatusGlyph } from "./status-glyph";
import { firstStart, isSleep, kindOf, statusText, tookMillis } from "./words";

type Fact = [label: string, value: ReactNode];

const time = (value: string | undefined) =>
  value ? <RelativeTime value={value} /> : undefined;

const runLink = (id: string | null | undefined) =>
  id ? <RunLink id={id} /> : undefined;

const took = (node: GraphNode) =>
  node.started_at ? <Took node={node} /> : undefined;

const DISPATCH_MODES = { http: "HTTP call", worker: "Worker" } as const;

function triggerFacts(run: Run): Fact[] {
  return [
    ["Started by", triggerLabel(run.triggered_by)],
    [
      "Schedule",
      run.schedule_id ? run.schedule_name || run.schedule_id : undefined,
    ],
    ["Parent run", runLink(run.parent_run_id)],
    ["Replay of", runLink(run.replay_of_run_id)],
    ["Created", time(run.created_at)],
    ["Scheduled for", time(run.scheduled_at)],
  ];
}

function resultFacts(run: Run, model: GraphModel): Fact[] {
  const start = firstStart(run, model);
  const duration = tookMillis({
    started_at: start,
    finished_at: run.finished_at,
  });
  return [
    ["Created", time(run.created_at)],
    ["Started", time(start)],
    ["Finished", time(run.finished_at)],
    ["Duration", duration === undefined ? undefined : formatMillis(duration)],
  ];
}

function nodeFacts(run: Run, node: GraphNode): Fact[] {
  const isAttempt = node.kind === "attempt";
  return [
    ["Kind", node.step ? kindOf(node.kind).label : undefined],
    ["Branch", node.branch],
    ["Queue", node.kind === "queue" ? run.queue_name : undefined],
    [
      "Sent by",
      isAttempt && run.dispatch_mode
        ? DISPATCH_MODES[run.dispatch_mode]
        : undefined,
    ],
    [
      isAttempt ? "Attempt" : "Tries",
      isAttempt && run.max_attempts
        ? `${node.attempt} of ${run.max_attempts}`
        : node.attempt,
    ],
    [node.kind === "queue" ? "Since" : "Started", time(node.started_at)],
    ["Duration", took(node)],
    ["Next try", time(node.nextTryAt)],
    [isSleep(node) ? "Wakes" : "Times out", time(node.waitUntil)],
    ["Run", runLink(node.childRunId)],
  ];
}

function factsOf(run: Run, model: GraphModel, node: GraphNode): Fact[] {
  switch (node.kind) {
    case "trigger":
      return triggerFacts(run);
    case "result":
    case "between_steps":
      return resultFacts(run, model);
    default:
      return nodeFacts(run, node);
  }
}

const TRACE_PARTS: {
  key: keyof ExecutionTrace;
  label: string;
  color: string;
}[] = [
  { key: "queue_wait_ms", label: "Queue", color: "var(--warning)" },
  { key: "dequeue_ms", label: "Pick up", color: "var(--chart-5)" },
  { key: "dispatch_ms", label: "Dispatch", color: "var(--chart-4)" },
  { key: "connect_ms", label: "Connect", color: "var(--chart-3)" },
  { key: "ttfb_ms", label: "First byte", color: "var(--success)" },
  { key: "transfer_ms", label: "Transfer", color: "var(--chart-1)" },
];

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-1.5">
      <h3 className="font-medium text-xs">{title}</h3>
      {children}
    </div>
  );
}

function StepResult({ node }: { node: GraphNode }) {
  const { step } = node;
  if (!step) {
    return null;
  }
  if (step.output_ref) {
    return (
      <p className="text-muted-foreground text-sm">
        The result is {formatBytes(step.output_ref.size)}, too large to show
        here.
      </p>
    );
  }
  if (step.output !== undefined && step.output !== null) {
    return (
      <Section title="Saved result">
        <CodeBlock
          code={JSON.stringify(step.output, null, 2)}
          language="json"
          maxHeight={280}
          wrap
        />
      </Section>
    );
  }
  return node.status === "completed" ? (
    <p className="text-muted-foreground text-sm">
      This step has no saved result.
    </p>
  ) : null;
}

type NodePanelProps = {
  run: Run;
  model: GraphModel;
  node: GraphNode;
  /** Leaves out the result of the run, for a sheet that shows it itself. */
  compact?: boolean;
};

/** All that is known of the selected part of a run. */
export function NodePanel({
  run,
  model,
  node,
  compact = false,
}: NodePanelProps) {
  const { icon } = kindOf(node.kind);
  const facts = factsOf(run, model, node).filter(
    ([, value]) => value !== undefined && value !== ""
  );
  // An attempt and the result belong to the run, which knows why it failed.
  const reason =
    node.error && !node.step && run.failure_reason
      ? FAILURE_REASON_LABELS[run.failure_reason]
      : undefined;
  const hasResult =
    (run.result !== undefined && run.result !== null) || run.result_ref;
  const trace =
    node.kind === (run.kind === "job" ? "attempt" : "result")
      ? run.dispatch_trace
      : undefined;
  return (
    <section
      aria-label="Selected step"
      className="flex min-w-0 flex-col gap-4 p-4"
    >
      <div className="flex min-w-0 flex-col gap-1">
        <div className="flex min-w-0 items-start gap-2">
          <HugeiconsIcon
            aria-hidden="true"
            className="mt-0.5 shrink-0 text-muted-foreground"
            icon={icon}
            size={16}
            strokeWidth={2}
          />
          <h2 className="min-w-0 break-words font-medium text-sm">
            {node.label}
          </h2>
        </div>
        {node.status && !node.note ? (
          <p className="flex items-center gap-1.5 text-muted-foreground text-xs">
            <StatusGlyph
              reached={node.reached || isOpen(node)}
              status={node.status}
            />
            {statusText(node)}
          </p>
        ) : null}
      </div>
      {node.error ? (
        <Section title={reason ?? "Error"}>
          <pre
            className="max-h-52 overflow-y-auto whitespace-pre-wrap break-words rounded-md bg-destructive-soft p-3 font-mono text-xs leading-5"
            // It scrolls when the error is long, which a keyboard has to reach too.
            // biome-ignore lint/a11y/noNoninteractiveTabindex: a scroll container needs the focus.
            tabIndex={0}
          >
            {node.error}
          </pre>
        </Section>
      ) : null}
      {node.kind === "earlier_tries" ? (
        <p className="text-muted-foreground text-sm">
          These did not finish the run. Only the last attempt keeps its own
          times and error.
        </p>
      ) : null}
      <DescriptionList orientation="horizontal" size="sm">
        {facts.map(([label, value]) => (
          <Fragment key={label}>
            <DescriptionTerm>{label}</DescriptionTerm>
            <DescriptionDetails className="min-w-0 break-words tabular-nums">
              {value}
            </DescriptionDetails>
          </Fragment>
        ))}
      </DescriptionList>
      {trace ? (
        <Section title="Last call">
          <ExecutionTraceBar
            formatValue={(value) => `${value}ms`}
            segments={TRACE_PARTS.map(({ key, label, color }) => ({
              label,
              color,
              value: trace[key],
            }))}
            size="sm"
            total={trace.total_ms || 1}
          />
        </Section>
      ) : null}
      <StepResult node={node} />
      {node.kind === "result" && hasResult && !compact ? (
        <Section title="Returned">
          <RunValue empty="No result" maxHeight={200} name="result" run={run} />
        </Section>
      ) : null}
    </section>
  );
}
