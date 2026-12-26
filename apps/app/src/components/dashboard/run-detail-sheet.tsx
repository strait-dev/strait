import { HugeiconsIcon } from "@hugeicons/react";
import {
  Accordion,
  AccordionContent,
  AccordionItem,
  AccordionTrigger,
} from "@setluca/ui/components/accordion";
import { Button } from "@setluca/ui/components/button";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import {
  Sheet,
  SheetContent,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from "@setluca/ui/components/sheet";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { useState } from "react";
import { RelativeTime } from "@/components/common/relative-time";
import { RunValue } from "@/components/dashboard/run-value";
import { useRunTargetNames } from "@/components/dashboard/use-run-target-names";
import { RunStory } from "@/components/run-graph/run-story";
import { CancelRunsDialog } from "@/components/runs/cancel-runs-dialog";
import { RunTargetLink } from "@/components/runs/run-target";
import type {
  PaginatedResponse,
  Run,
  RunEvent,
  RunSummary,
} from "@/hooks/api/types";
import {
  runEventsQueryOptions,
  runQueryOptions,
  useReplayRun,
} from "@/hooks/api/use-runs";
import type { ProjectPermissionFlags } from "@/hooks/auth/use-project-permissions";
import { formatDuration } from "@/lib/format";
import {
  BriefcaseIcon,
  ClockIcon,
  RefreshIcon,
  XCircleIcon,
} from "@/lib/icons";
import { canReplayRun } from "@/lib/resource-permissions";
import { runEnded, shownStatus } from "@/lib/run-status";
import { RUN_KIND_LABELS, triggerLabel } from "@/lib/status";

type RunDetailSheetProps = {
  run: RunSummary | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  permissions: ProjectPermissionFlags;
};

const RunDetailSheet = ({
  run,
  open,
  onOpenChange,
  permissions,
}: RunDetailSheetProps) => {
  const replayRun = useReplayRun();
  const [cancelIds, setCancelIds] = useState<string[]>([]);
  const nameOf = useRunTargetNames();
  const { data: eventsData } = useQuery({
    ...runEventsQueryOptions(run?.id ?? ""),
    enabled: Boolean(run?.id) && open,
  }) as { data: PaginatedResponse<RunEvent> | undefined };
  const events = eventsData?.data ?? [];
  // The row comes from a list, which leaves these fields to the run detail.
  const { data: detail } = useQuery({
    ...runQueryOptions(run?.id ?? ""),
    enabled: Boolean(run?.id) && open,
  }) as { data: Run | undefined };

  if (!run) {
    return null;
  }

  const canReplay = canReplayRun(permissions, run);

  return (
    <Sheet onOpenChange={onOpenChange} open={open}>
      <SheetContent
        className="flex flex-col overflow-y-auto"
        data-testid="run-detail-sheet"
      >
        <SheetHeader>
          <SheetTitle>{nameOf(run.target)}</SheetTitle>
          <p className="break-all font-mono text-muted-foreground text-xs">
            {run.id}
          </p>
        </SheetHeader>

        <div className="mt-4 flex-1 space-y-6 overflow-y-auto px-6">
          {/* Status */}
          <div className="flex items-center gap-2">
            <StatusBadge status={shownStatus(run)} />
          </div>

          <DescriptionList orientation="horizontal" size="sm">
            <DescriptionTerm icon={BriefcaseIcon}>
              {RUN_KIND_LABELS[run.kind]}
            </DescriptionTerm>
            <DescriptionDetails>
              <RunTargetLink full run={run} />
            </DescriptionDetails>
          </DescriptionList>

          {detail ? (
            // Another run starts with nothing selected.
            <RunStory compact key={detail.id} run={detail} />
          ) : (
            <Skeleton className="h-64 w-full" />
          )}

          {/* Execution details */}
          <div>
            <h3 className="mb-3 text-section-title">Execution details</h3>
            <DescriptionList orientation="horizontal" size="sm">
              {run.attempt === undefined ? null : (
                <>
                  <DescriptionTerm>Attempt</DescriptionTerm>
                  <DescriptionDetails className="tabular-nums">
                    {run.attempt}
                  </DescriptionDetails>
                </>
              )}
              <DescriptionTerm>Started by</DescriptionTerm>
              <DescriptionDetails>
                {triggerLabel(run.triggered_by)}
              </DescriptionDetails>
              <DescriptionTerm icon={ClockIcon}>Duration</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {formatDuration(
                  run.started_at ?? null,
                  run.finished_at ?? null
                )}
              </DescriptionDetails>
              <DescriptionTerm>Started</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {run.started_at ? <RelativeTime value={run.started_at} /> : "-"}
              </DescriptionDetails>
              <DescriptionTerm>Finished</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {run.finished_at ? (
                  <RelativeTime value={run.finished_at} />
                ) : (
                  "-"
                )}
              </DescriptionDetails>
            </DescriptionList>
          </div>

          <Accordion
            defaultValue={["logs", "payload"]}
            multiple
            variant="outline"
          >
            <AccordionItem value="logs">
              <AccordionTrigger>Logs ({events.length})</AccordionTrigger>
              <AccordionContent>
                {events.length === 0 ? (
                  <Empty border={false} className="py-2">
                    <EmptyHeader>
                      <EmptyTitle>No log events</EmptyTitle>
                      <EmptyDescription>
                        Log events for this run will appear here.
                      </EmptyDescription>
                    </EmptyHeader>
                  </Empty>
                ) : (
                  <CodeBlock
                    code={events
                      .map(
                        (e) =>
                          `[${new Date(e.created_at).toISOString()}] [${e.level?.toUpperCase() ?? "INFO"}] ${e.message}`
                      )
                      .join("\n")}
                    language="log"
                    maxHeight={200}
                    wrap
                  />
                )}
              </AccordionContent>
            </AccordionItem>
            <AccordionItem value="payload">
              <AccordionTrigger>Payload</AccordionTrigger>
              <AccordionContent>
                {detail ? (
                  <RunValue
                    empty="No payload"
                    maxHeight={200}
                    name="payload"
                    run={detail}
                  />
                ) : (
                  "Loading payload"
                )}
              </AccordionContent>
            </AccordionItem>
            {detail && (detail.result != null || detail.result_ref) && (
              <AccordionItem value="result">
                <AccordionTrigger>Result</AccordionTrigger>
                <AccordionContent>
                  <RunValue
                    empty="No result"
                    maxHeight={200}
                    name="result"
                    run={detail}
                  />
                </AccordionContent>
              </AccordionItem>
            )}
          </Accordion>
        </div>
        <SheetFooter>
          <Button
            className="sm:flex-1"
            render={<Link params={{ id: run.id }} to="/app/runs/$id" />}
            variant="outline"
          >
            View details
          </Button>
          {canReplay && runEnded(run.status) && (
            <Button
              className="sm:flex-1"
              disabled={replayRun.isPending}
              onClick={() => replayRun.mutate({ run_id: run.id })}
              variant="outline"
            >
              <HugeiconsIcon className="size-4" icon={RefreshIcon} />
              Replay
            </Button>
          )}
          {permissions.canWriteRuns && !runEnded(run.status) && (
            <Button
              className="sm:flex-1"
              onClick={() => setCancelIds([run.id])}
              variant="outline"
            >
              <HugeiconsIcon className="size-4" icon={XCircleIcon} />
              Cancel
            </Button>
          )}
        </SheetFooter>
        <CancelRunsDialog ids={cancelIds} onClose={() => setCancelIds([])} />
      </SheetContent>
    </Sheet>
  );
};

export default RunDetailSheet;
