import {
  ActivityFeed,
  type ActivityItem,
} from "@strait/ui/components/activity-feed";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@strait/ui/components/card";
import { ChartEmptyState } from "@strait/ui/components/chart-empty-state";
import { useQuery } from "@tanstack/react-query";
import type { PaginatedResponse, RunSummary } from "@/hooks/api/types";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { ActivityIcon } from "@/lib/icons";
import { shortRunId } from "@/lib/run-id";
import { RUN_KIND_LABELS } from "@/lib/status";

function runToMessage(run: RunSummary): string {
  const target = `${RUN_KIND_LABELS[run.kind]} ${run.target.id}`;
  switch (run.status) {
    case "completed":
      return `${target} completed`;
    case "running":
      return `${target} started (${shortRunId(run.id)})`;
    case "failed":
      return `${target} failed: ${run.error || "unknown error"}`;
    case "timed_out":
      return `${target} timed out`;
    case "canceled":
      return `${target} canceled`;
    case "queued":
      return `${target} queued`;
    case "dead_letter":
      return `${target} became a dead letter`;
    default:
      return `${target} ${run.status}`;
  }
}

const LiveActivityFeed = ({ hasProject = true }: { hasProject?: boolean }) => {
  const { data } = useQuery({
    ...runsQueryOptions({ limit: 20, top_level: true }),
    enabled: hasProject,
  });
  const typed = data as PaginatedResponse<RunSummary> | undefined;
  const runs = typed?.data ?? [];
  const items: ActivityItem[] = runs.map((run) => ({
    id: run.id,
    status: run.status,
    title: runToMessage(run),
    timestamp: run.created_at,
  }));

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="font-medium text-sm">Live activity</CardTitle>
      </CardHeader>
      <CardContent className="p-0">
        <ActivityFeed
          className="px-6 pb-6"
          emptyState={
            <div className="py-8">
              <ChartEmptyState
                icon={ActivityIcon}
                message={
                  hasProject
                    ? "No recent activity yet."
                    : "Create a project to see live activity."
                }
              />
            </div>
          }
          items={items}
        />
      </CardContent>
    </Card>
  );
};

export default LiveActivityFeed;
