import {
  Card,
  CardAction,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Progress } from "@setluca/ui/components/progress";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";

import { projectBudgetQueryOptions } from "@/hooks/usage/use-project-budget";
import { projectCostsQueryOptions } from "@/hooks/usage/use-project-costs";
import { formatMicroUsd } from "@/lib/format";

const ProjectCostCard = ({ activeProjectId }: { activeProjectId: string }) => {
  const { data: costs } = useQuery(projectCostsQueryOptions());
  const { data: budget } = useQuery(projectBudgetQueryOptions(activeProjectId));
  const project = costs?.find((c) => c.project_id === activeProjectId);

  if (!project) {
    return null;
  }

  const limit = budget?.limit_microusd ?? 0;
  const used = budget?.percent_used ?? 0;

  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>Cost this month</CardTitle>
        <CardAction>
          <Link
            className="rounded-sm text-muted-foreground text-sm hover:text-foreground hover:underline"
            to="/app/usage"
          >
            View usage
          </Link>
        </CardAction>
      </CardHeader>
      <CardContent className="grid gap-3">
        <p className="font-medium text-2xl">
          {formatMicroUsd(project.total_microusd)}
        </p>
        {limit > 0 ? (
          <div className="grid gap-1.5">
            <Progress
              aria-label="Budget used"
              className="h-1"
              value={Math.min(used, 100)}
            />
            <p className="text-muted-foreground text-xs tabular-nums">
              {used.toFixed(0)}% of the {formatMicroUsd(limit)} budget
            </p>
          </div>
        ) : null}
      </CardContent>
    </Card>
  );
};

export default ProjectCostCard;
