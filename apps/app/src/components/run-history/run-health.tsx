import { Button } from "@setluca/ui/components/button";
import { Card } from "@setluca/ui/components/card";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";
import InlineError from "@/components/common/inline-error";
import { RelativeTime } from "@/components/common/relative-time";
import { statusColor } from "@/lib/status-color";
import type { HealthNumbers } from "./health-numbers";
import {
  formatRate,
  type HistoryRun,
  type RunNumbers,
  runNumbers,
  statusText,
} from "./history";
import { RunHistoryChart } from "./run-history-chart";

type RunHealthProps = {
  /** Under the title of an empty chart: how to get a first run. */
  emptyHint: string;
  isError?: boolean;
  /** Undefined while they load. */
  numbers: HealthNumbers | undefined;
  onRetry?: () => void;
  /** Which stretch of time the numbers cover. */
  period?: ReactNode;
  /** Undefined while they load. */
  runs: HistoryRun[] | undefined;
};

/** How a job, a pipeline, a workflow or a schedule is doing. It leads the page of each. */
export function RunHealth({
  emptyHint,
  isError = false,
  numbers,
  onRetry,
  period,
  runs,
}: RunHealthProps) {
  return (
    <Card
      aria-label="Health"
      className="gap-0 overflow-hidden py-0"
      role="region"
    >
      <div className="flex flex-col gap-6 p-4 sm:p-6">
        <div className="flex flex-wrap items-start justify-between gap-x-10 gap-y-5">
          <Numbers numbers={numbers} />
          {period}
        </div>
        <History
          emptyHint={emptyHint}
          isError={isError}
          onRetry={onRetry}
          runs={runs}
        />
      </div>
      {runs ? <LastFailure numbers={runNumbers(runs)} /> : null}
    </Card>
  );
}

function Numbers({ numbers }: { numbers: HealthNumbers | undefined }) {
  if (!numbers) {
    return <Skeleton className="h-16 w-72 max-w-full" />;
  }
  return (
    <dl className="flex flex-wrap items-start gap-x-10 gap-y-5">
      <div className="flex min-w-36 flex-col">
        <dt className="text-muted-foreground text-sm">Success rate</dt>
        <dd className="font-medium text-4xl tabular-nums tracking-tight">
          {numbers.successRate === null ? "-" : formatRate(numbers.successRate)}
        </dd>
        <dd className="text-muted-foreground text-xs tabular-nums">
          {numbers.detail}
        </dd>
      </div>
      {numbers.others.map(({ label, note, value }) => (
        <div className="flex flex-col" key={label}>
          <dt className="text-muted-foreground text-sm">{label}</dt>
          <dd className="text-lg tabular-nums leading-10">{value}</dd>
          {note ? (
            <dd className="text-muted-foreground text-xs">{note}</dd>
          ) : null}
        </div>
      ))}
    </dl>
  );
}

function History({
  emptyHint,
  isError,
  onRetry,
  runs,
}: Pick<RunHealthProps, "emptyHint" | "isError" | "onRetry" | "runs">) {
  if (isError) {
    return (
      <InlineError
        message="The runs could not be loaded"
        onRetry={onRetry ?? (() => undefined)}
      />
    );
  }
  if (!runs) {
    return <Skeleton className="h-40 w-full" />;
  }
  if (runs.length === 0) {
    return (
      <div className="flex h-36 flex-col items-center justify-center gap-1 rounded-md border border-dashed text-center">
        <p className="text-sm">No runs yet</p>
        <p className="px-4 text-muted-foreground text-sm">{emptyHint}</p>
      </div>
    );
  }
  return <RunHistoryChart runs={runs} />;
}

function failureTitle({ failuresInARow, lastFailure }: RunNumbers): string {
  if (failuresInARow > 1) {
    return `The last ${failuresInARow} runs failed`;
  }
  return failuresInARow === 1 && lastFailure
    ? `The last run ${lastFailure.status === "timed_out" ? "timed out" : "failed"}`
    : "Last failure";
}

function LastFailure({ numbers }: { numbers: RunNumbers }) {
  const { failuresInARow, lastFailure } = numbers;
  if (!lastFailure) {
    return null;
  }
  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-2 border-t bg-muted/40 px-4 py-3 text-sm sm:px-6">
      <span
        aria-hidden="true"
        className="size-2 shrink-0 rounded-[2px]"
        style={{
          backgroundColor: statusColor(
            failuresInARow > 0 ? lastFailure.status : "canceled"
          ),
        }}
      />
      <div className="min-w-0 flex-1 basis-64">
        <p>
          {failureTitle(numbers)}{" "}
          <span className="text-muted-foreground">
            <RelativeTime value={lastFailure.created_at} />
          </span>
        </p>
        <p
          className="truncate font-mono text-muted-foreground text-xs"
          title={lastFailure.error}
        >
          {lastFailure.error || statusText(lastFailure.status)}
        </p>
      </div>
      <Button
        render={<Link params={{ id: lastFailure.id }} to="/app/runs/$id" />}
        variant="outline"
      >
        Open failed run
      </Button>
    </div>
  );
}
