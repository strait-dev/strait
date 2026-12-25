import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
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
import { foldFinished, isFold } from "./fold";
import { focusOf, type GraphModel, hasFailed, isOpen, runGraph } from "./model";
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

/** Folds the long lines of finished steps until a person opens one. */
function useFold(
  model: GraphModel,
  pickedId: string | undefined,
  onPick: (id: string | undefined) => void
) {
  const [showsAll, setShowsAll] = useState(false);
  const folded = useMemo(
    () => foldFinished(model, pickedId),
    [model, pickedId]
  );
  return {
    drawn: showsAll ? model : folded,
    foldAgain:
      showsAll && folded !== model ? () => setShowsAll(false) : undefined,
    pickInGraph: (id: string | undefined) => {
      if (id && isFold(id)) {
        setShowsAll(true);
      } else {
        onPick(id);
      }
    },
  };
}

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
  const { drawn, foldAgain, pickInGraph } = useFold(
    model,
    pickedId,
    setPickedId
  );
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
      <StoryHeadline
        compact={compact}
        onFold={foldAgain}
        status={isMissing ? run.status : tone}
      >
        {isLoading ? "Loading what happened" : headlineOf(run, model, focus)}
      </StoryHeadline>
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
          model={drawn}
          onSelect={pickInGraph}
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

/** Where the run is or ended, in one line. */
function StoryHeadline({
  children,
  compact,
  onFold,
  status,
}: {
  children: string;
  compact: boolean;
  /** Folds the finished steps again. Left out while nothing is unfolded. */
  onFold?: () => void;
  status: string;
}) {
  return (
    <div className="flex min-h-12 items-center gap-2 border-b px-4 py-2">
      <p
        className={cn(
          "flex min-w-0 flex-1 items-center gap-2 font-medium",
          compact ? "text-sm" : "text-base"
        )}
        role="status"
      >
        <StatusGlyph status={status} />
        <span className="min-w-0 break-words">{children}</span>
      </p>
      {onFold ? (
        <Button onClick={onFold} size="xs" variant="outline">
          Fold finished steps
        </Button>
      ) : null}
    </div>
  );
}
