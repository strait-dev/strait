import { HugeiconsIcon } from "@hugeicons/react";
import type { BadgeProps } from "@setluca/ui/components/badge";
import { Badge } from "@setluca/ui/components/badge";
import { Button } from "@setluca/ui/components/button";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import {
  Item,
  ItemActions,
  ItemContent,
  ItemGroup,
  ItemTitle,
} from "@setluca/ui/components/item";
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
import { RecentRuns } from "@/components/runs/recent-runs";
import type {
  Pipeline,
  PipelineStep,
  PipelineStepType,
} from "@/hooks/api/types";
import {
  pipelineStepsQueryOptions,
  useTriggerPipeline,
} from "@/hooks/api/use-pipelines";
import { formatLimit } from "@/lib/format";
import { ClockIcon, PlayActionIcon, TagIcon } from "@/lib/icons";

type PipelineDetailSheetProps = {
  pipeline: Pipeline | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
};

const STEP_TYPE_BADGE_VARIANTS = {
  job: "info-light",
  approval: "warning-light",
  sub_pipeline: "secondary-light",
  wait_for_event: "primary-light",
  sleep: "secondary-light",
} satisfies Record<PipelineStepType, BadgeProps["variant"]>;

function PipelineSteps({ pipelineId }: { pipelineId: string }) {
  const {
    data: answer,
    isError,
    isPending,
  } = useQuery(pipelineStepsQueryOptions(pipelineId));

  if (isPending) {
    return <Skeleton className="h-10 w-full rounded-lg" />;
  }
  if (isError) {
    return (
      <p className="text-muted-foreground text-sm">
        The steps could not be loaded.
      </p>
    );
  }
  const steps = answer as PipelineStep[];
  if (steps.length === 0) {
    return <p className="text-muted-foreground text-sm">No steps.</p>;
  }
  return (
    <ItemGroup className="gap-2">
      {steps.map((step) => {
        const type = step.step_type ?? "job";
        return (
          <Item key={step.id} size="xs" variant="outline">
            <ItemContent>
              <ItemTitle>{step.step_ref}</ItemTitle>
            </ItemContent>
            <ItemActions>
              <Badge
                dot
                radius="md"
                size="xs"
                variant={STEP_TYPE_BADGE_VARIANTS[type]}
              >
                {type.replaceAll("_", " ")}
              </Badge>
            </ItemActions>
          </Item>
        );
      })}
    </ItemGroup>
  );
}

const PipelineDetailSheet = ({
  pipeline,
  open,
  onOpenChange,
}: PipelineDetailSheetProps) => {
  const triggerPipeline = useTriggerPipeline();

  if (!pipeline) {
    return null;
  }

  return (
    <Sheet onOpenChange={onOpenChange} open={open}>
      <SheetContent className="flex flex-col overflow-y-auto">
        <SheetHeader>
          <SheetTitle>{pipeline.name}</SheetTitle>
        </SheetHeader>

        <div className="mt-4 flex-1 space-y-6 overflow-y-auto px-6">
          {/* Status */}
          <div className="flex items-center gap-2">
            <StatusBadge
              showDot
              status={pipeline.enabled ? "enabled" : "paused"}
            />
            <span className="text-muted-foreground text-sm">
              v{pipeline.version}
            </span>
          </div>

          {/* Steps */}
          <div>
            <h3 className="mb-3 text-section-title">Steps</h3>
            <PipelineSteps pipelineId={pipeline.id} />
          </div>

          {/* Recent runs */}
          <div>
            <h3 className="mb-3 text-section-title">Recent runs</h3>
            <RecentRuns targetId={pipeline.id} />
          </div>

          {/* Configuration */}
          <div>
            <h3 className="mb-3 text-section-title">Configuration</h3>
            <DescriptionList orientation="horizontal" size="sm">
              <DescriptionTerm icon={ClockIcon}>Timeout</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {formatLimit(pipeline.timeout_secs, "s")}
              </DescriptionDetails>
              <DescriptionTerm>Max concurrent</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {formatLimit(pipeline.max_concurrent_runs)}
              </DescriptionDetails>
              <DescriptionTerm>Max parallel steps</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {formatLimit(pipeline.max_parallel_steps)}
              </DescriptionDetails>
            </DescriptionList>
          </div>

          {/* Tags */}
          {pipeline.tags && Object.keys(pipeline.tags).length > 0 && (
            <div>
              <h3 className="mb-3 flex items-center gap-1.5 text-section-title">
                <HugeiconsIcon className="size-4" icon={TagIcon} />
                Tags
              </h3>
              <div className="flex flex-wrap gap-1.5">
                {Object.entries(pipeline.tags).map(([key, val]) => (
                  <Badge key={key} variant="secondary">
                    {key}: {val}
                  </Badge>
                ))}
              </div>
            </div>
          )}
        </div>

        <SheetFooter>
          <Button
            className="flex-1"
            render={
              <Link params={{ id: pipeline.id }} to="/app/pipelines/$id" />
            }
            variant="outline"
          >
            View details
          </Button>
          <Button
            className="flex-1"
            disabled={triggerPipeline.isPending}
            onClick={() => triggerPipeline.mutate({ pipelineId: pipeline.id })}
          >
            <HugeiconsIcon className="size-4" icon={PlayActionIcon} />
            Trigger
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
};

export default PipelineDetailSheet;
