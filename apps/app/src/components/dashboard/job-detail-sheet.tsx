import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import {
  Sheet,
  SheetContent,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from "@setluca/ui/components/sheet";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { Link } from "@tanstack/react-router";
import { Tags } from "@/components/run-history/tags";
import { RecentRuns } from "@/components/runs/recent-runs";
import type { Job } from "@/hooks/api/types";
import { useTriggerJob } from "@/hooks/api/use-jobs";
import { ClockIcon, GlobeIcon, PlayActionIcon, RefreshIcon } from "@/lib/icons";

type JobDetailSheetProps = {
  job: Job | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
};

const JobDetailSheet = ({ job, open, onOpenChange }: JobDetailSheetProps) => {
  const triggerJob = useTriggerJob();

  if (!job) {
    return null;
  }

  return (
    <Sheet onOpenChange={onOpenChange} open={open}>
      <SheetContent className="flex flex-col overflow-y-auto">
        <SheetHeader>
          <SheetTitle>{job.name}</SheetTitle>
        </SheetHeader>

        <div className="mt-4 flex-1 space-y-6 overflow-y-auto overscroll-contain px-6">
          <StatusBadge
            showDot
            status={job.paused_at || !job.enabled ? "paused" : "enabled"}
          />

          {/* Recent runs */}
          <div>
            <h3 className="mb-3 text-section-title">Recent runs</h3>
            <RecentRuns targetId={job.id} />
          </div>

          {/* Configuration */}
          <div>
            <h3 className="mb-3 text-section-title">Configuration</h3>
            <DescriptionList orientation="horizontal" size="sm">
              <DescriptionTerm icon={GlobeIcon}>Endpoint</DescriptionTerm>
              <DescriptionDetails className="truncate font-mono">
                {job.endpoint_url || "-"}
              </DescriptionDetails>
              <DescriptionTerm icon={RefreshIcon}>Max attempts</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {job.max_attempts}
              </DescriptionDetails>
              <DescriptionTerm icon={ClockIcon}>Timeout</DescriptionTerm>
              <DescriptionDetails className="tabular-nums">
                {job.timeout_secs}s
              </DescriptionDetails>
            </DescriptionList>
          </div>

          <Tags tags={job.tags} />
        </div>

        <SheetFooter>
          <Button
            className="flex-1"
            render={<Link params={{ id: job.id }} to="/app/jobs/$id" />}
            variant="outline"
          >
            View details
          </Button>
          <Button
            className="flex-1"
            disabled={triggerJob.isPending}
            onClick={() => triggerJob.mutate({ id: job.id })}
          >
            <HugeiconsIcon className="size-4" icon={PlayActionIcon} />
            Trigger
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
};

export default JobDetailSheet;
