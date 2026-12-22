import { Badge } from "@setluca/ui/components/badge";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@setluca/ui/components/table";
import { useQuery } from "@tanstack/react-query";
import { Fragment, type ReactNode } from "react";
import { RunSteps } from "@/components/runs/run-steps";
import { RunLink, RunTargetLink } from "@/components/runs/run-target";
import type {
  PaginatedResponse,
  Run,
  RunStep,
  RunSummary,
} from "@/hooks/api/types";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { RUN_KIND_LABELS } from "@/lib/status";

const UNDO_LABELS = {
  running: "Running",
  done: "Done",
  failed: "Failed",
} as const;

type Fact = { label: string; value: ReactNode };

function jobFacts(run: Run): Fact[] {
  return [
    {
      label: "Attempt",
      value: run.max_attempts
        ? `${run.attempt ?? 0} of ${run.max_attempts}`
        : run.attempt,
    },
    { label: "Dispatch", value: run.dispatch_mode },
    { label: "Queue", value: run.queue_name },
    { label: "Priority", value: run.priority ?? 0 },
    {
      label: "Continues",
      value: run.job?.continued_from_run_id ? (
        <RunLink id={run.job.continued_from_run_id} />
      ) : undefined,
    },
  ];
}

function pipelineFacts(run: Run): Fact[] {
  const { pipeline } = run;
  return [
    {
      label: "Undo",
      value: pipeline?.undo_status ? UNDO_LABELS[pipeline.undo_status] : "None",
    },
    {
      label: "Waits for the undo of",
      value: pipeline?.waits_for_undo_of ? (
        <RunLink id={pipeline.waits_for_undo_of} />
      ) : undefined,
    },
    { label: "Max parallel steps", value: pipeline?.max_parallel_steps },
    {
      label: "Step overrides",
      value: pipeline?.step_overrides?.length
        ? pipeline.step_overrides.map((override) => (
            <Badge className="mr-1" key={override.step_ref} variant="secondary">
              {override.step_ref}: {override.enabled ? "on" : "off"}
            </Badge>
          ))
        : undefined,
    },
  ];
}

function workflowFacts(run: Run): Fact[] {
  return [
    { label: "Code version", value: run.target.code_version },
    { label: "Attempt", value: run.attempt },
    { label: "Dispatch", value: run.dispatch_mode },
    { label: "Queue", value: run.queue_name },
  ];
}

const FACTS = {
  job: jobFacts,
  pipeline: pipelineFacts,
  workflow: workflowFacts,
} as const;

/** What only a run of this kind has: its facts, its steps and its runs. */
export function RunKindBlock({
  run,
  steps,
  hasMoreSteps,
}: {
  run: Run;
  steps: RunStep[];
  /** Whether the run has more steps than `steps`. */
  hasMoreSteps: boolean;
}) {
  const facts = FACTS[run.kind](run).filter(
    ({ value }) => value !== undefined && value !== ""
  );
  return (
    <Card className="mb-6">
      <CardHeader>
        <CardTitle>{RUN_KIND_LABELS[run.kind]}</CardTitle>
      </CardHeader>
      <CardContent className="flex flex-col gap-6">
        <DescriptionList orientation="horizontal" size="sm">
          <DescriptionTerm>{RUN_KIND_LABELS[run.kind]} ID</DescriptionTerm>
          <DescriptionDetails>
            <RunTargetLink full run={run} />
          </DescriptionDetails>
          {facts.map(({ label, value }) => (
            <Fragment key={label}>
              <DescriptionTerm>{label}</DescriptionTerm>
              <DescriptionDetails className="font-mono">
                {value}
              </DescriptionDetails>
            </Fragment>
          ))}
        </DescriptionList>
        {run.kind === "job" ? null : (
          <RunSteps hasMore={hasMoreSteps} run={run} steps={steps} />
        )}
        <ChildRuns runId={run.id} />
      </CardContent>
    </Card>
  );
}

const CHILD_RUNS_LIMIT = 50;

/** The runs that this run started. Nothing for a run that started none. */
function ChildRuns({ runId }: { runId: string }) {
  const { data } = useQuery({
    ...runsQueryOptions({ parent_run_id: runId, limit: CHILD_RUNS_LIMIT }),
    throwOnError: false,
  }) as { data: PaginatedResponse<RunSummary> | undefined };
  if (!data?.data.length) {
    return null;
  }
  return (
    <section aria-label="Runs it started" className="flex flex-col gap-2">
      <h2 className="font-medium text-sm">Runs it started</h2>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Run ID</TableHead>
            <TableHead>Kind</TableHead>
            <TableHead>Target</TableHead>
            <TableHead>Status</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {data.data.map((child) => (
            <TableRow key={child.id}>
              <TableCell className="font-mono text-sm">
                <RunLink id={child.id} />
              </TableCell>
              <TableCell>{RUN_KIND_LABELS[child.kind]}</TableCell>
              <TableCell>
                <RunTargetLink run={child} />
              </TableCell>
              <TableCell>
                <StatusBadge status={child.status} />
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      {data.has_more ? (
        <p className="text-muted-foreground text-sm">
          Only the newest {CHILD_RUNS_LIMIT} are shown.
        </p>
      ) : null}
    </section>
  );
}
