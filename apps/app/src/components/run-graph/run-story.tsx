import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { cn } from "@setluca/ui/utils";
import { useQuery } from "@tanstack/react-query";
import { useMemo, useRef, useState } from "react";
import { RunSteps, timelineNodes } from "@/components/runs/run-steps";
import type {
  PaginatedResponse,
  Run,
  RunGraph,
  RunStep,
} from "@/hooks/api/types";
import {
  runGraphQueryOptions,
  runStepsQueryOptions,
} from "@/hooks/api/use-runs";
import { focusOf, hasFailed, isOpen, runGraph } from "./model";
import { NodePanel } from "./node-panel";
import { RunGraphView } from "./run-graph";
import { StatusGlyph } from "./status-glyph";
import { headlineOf } from "./words";

const NO_STEPS: RunStep[] = [];

type RunStoryProps = {
  run: Run;
  /** For a side sheet: a smaller graph, and no timeline. */
  compact?: boolean;
};

/**
 * What happened in a run: where it is or ended in one line, its graph, the selected step and the timeline. The live
 * updates of the project read the queries again, so all of it moves while the run does.
 */
export function RunStory({ run, compact = false }: RunStoryProps) {
  const hasSteps = run.kind !== "job";
  const isPipeline = run.kind === "pipeline";
  const stepsQuery = useQuery({
    ...runStepsQueryOptions(run.id),
    enabled: hasSteps,
    throwOnError: false,
  }) as { data: PaginatedResponse<RunStep> | undefined; isError: boolean };
  const graphQuery = useQuery({
    ...runGraphQueryOptions(run.id),
    enabled: isPipeline,
    throwOnError: false,
  }) as { data: RunGraph | undefined; isError: boolean };
  const steps = stepsQuery.data?.data ?? NO_STEPS;
  const graph = graphQuery.data;
  const model = useMemo(() => runGraph(run, steps, graph), [run, steps, graph]);
  const focus = focusOf(run, model);
  const [pickedId, setPickedId] = useState<string>();
  const panel = useRef<HTMLDivElement>(null);
  const pickInTimeline = (id: string) => {
    setPickedId(id);
    // On a phone the panel is above the list, so what was picked could change out of sight.
    panel.current?.scrollIntoView({ block: "nearest" });
  };
  const picked = model.nodes.find(({ id }) => id === pickedId);
  const selected = picked ?? focus;
  const isMissing =
    (hasSteps && !stepsQuery.data) || (isPipeline && graph === undefined);
  const failedToLoad = isMissing && (stepsQuery.isError || graphQuery.isError);
  const isLoading = isMissing && !failedToLoad;
  const tone =
    focus?.status && (hasFailed(focus) || isOpen(focus))
      ? focus.status
      : run.status;

  return (
    <section
      aria-label="What happened"
      className="@container overflow-hidden rounded-lg border bg-card"
    >
      <p
        className={cn(
          "flex min-w-0 items-center gap-2 border-b px-4 py-3 font-medium",
          compact ? "text-sm" : "text-base"
        )}
        role="status"
      >
        <StatusGlyph status={isMissing ? run.status : tone} />
        <span className="min-w-0 break-words">
          {isLoading ? "Loading what happened" : headlineOf(run, model, focus)}
        </span>
      </p>
      {failedToLoad ? (
        <Alert className="m-4 w-auto" variant="destructive">
          <AlertDescription>
            Unable to load the steps of this run. Reload the page to try again.
          </AlertDescription>
        </Alert>
      ) : (
        <RunGraphView
          className="border-b"
          compact={compact}
          focusId={focus?.id}
          isLoading={isLoading}
          label="Graph of the run"
          model={model}
          onSelect={setPickedId}
          pickedId={picked?.id}
        />
      )}
      {isMissing || !selected ? null : (
        <div
          className={cn(
            !compact &&
              "@4xl:grid @4xl:grid-cols-[22rem_minmax(0,1fr)] @4xl:divide-x max-@4xl:divide-y"
          )}
        >
          <div className="min-w-0" ref={panel}>
            <NodePanel
              compact={compact}
              model={model}
              node={selected}
              run={run}
            />
          </div>
          {compact ? null : (
            <RunSteps
              hasMore={stepsQuery.data?.has_more}
              nodes={timelineNodes(model.nodes)}
              onSelect={pickInTimeline}
              run={run}
              selectedId={selected.id}
            />
          )}
        </div>
      )}
    </section>
  );
}
