import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import type { ChartConfig } from "@setluca/ui/components/chart";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { BarChart } from "@setluca/ui/components/charts";
import { MetricCard } from "@setluca/ui/components/metric-card";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@setluca/ui/components/table";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { projectCostsQueryOptions } from "@/hooks/usage/use-project-costs";
import { BAR_SIZE, shortLabel } from "@/lib/charts";
import { formatMicroUsd } from "@/lib/format";
import ProjectBudgetDialog from "./project-budget-dialog";

type BudgetDialogState = {
  projectId: string;
  projectName: string;
} | null;

const COST_BY_PROJECT_CONFIG = {
  total_microusd: { label: "Total cost", color: "chart-1" },
} satisfies ChartConfig;

const ProjectCostsTab = () => {
  const { data: costs } = useQuery(projectCostsQueryOptions());
  const [budgetDialog, setBudgetDialog] = useState<BudgetDialogState>(null);

  const isEmpty = !costs || costs.length === 0;

  const totals = (costs ?? []).reduce(
    (acc, c) => ({
      runs: acc.runs + c.runs,
      spend: acc.spend + c.spend_microusd,
      total: acc.total + c.total_microusd,
    }),
    { runs: 0, spend: 0, total: 0 }
  );

  const sortedCosts = [...(costs ?? [])].sort(
    (a, b) => b.total_microusd - a.total_microusd
  );

  if (isEmpty) {
    return (
      <Card>
        <CardContent className="flex h-48 items-center justify-center">
          <ChartEmptyState message="No project cost data for this month." />
        </CardContent>
      </Card>
    );
  }

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-3">
        <MetricCard
          size="sm"
          title="Total runs"
          value={totals.runs.toLocaleString()}
        />
        <MetricCard
          size="sm"
          title="Run spend"
          value={formatMicroUsd(totals.spend)}
        />
        <MetricCard
          size="sm"
          title="Total cost"
          value={formatMicroUsd(totals.total)}
        />
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Cost by project</CardTitle>
        </CardHeader>
        <CardContent>
          <BarChart
            barSize={BAR_SIZE}
            config={COST_BY_PROJECT_CONFIG}
            containerHeight={Math.max(200, costs.length * 36)}
            data={sortedCosts}
            dataKey="name"
            layout="vertical"
            legend={false}
            valueFormatter={formatMicroUsd}
            yAxisProps={{ tickFormatter: shortLabel, width: 160 }}
          />
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Breakdown by project</CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Project</TableHead>
                <TableHead className="text-right">Runs</TableHead>
                <TableHead className="text-right">Run spend</TableHead>
                <TableHead className="text-right">Total</TableHead>
                <TableHead className="text-right">Budget</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {costs.map((entry) => (
                <TableRow key={entry.project_id}>
                  <TableCell className="font-medium">{entry.name}</TableCell>
                  <TableCell className="text-right tabular-nums">
                    {entry.runs.toLocaleString()}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {formatMicroUsd(entry.spend_microusd)}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {formatMicroUsd(entry.total_microusd)}
                  </TableCell>
                  <TableCell className="text-right">
                    <Button
                      aria-label={`Budget of ${entry.name}`}
                      onClick={() =>
                        setBudgetDialog({
                          projectId: entry.project_id,
                          projectName: entry.name,
                        })
                      }
                      size="xs"
                      variant="ghost"
                    >
                      Budget
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {budgetDialog && (
        <ProjectBudgetDialog
          onOpenChange={(open) => !open && setBudgetDialog(null)}
          open={!!budgetDialog}
          projectId={budgetDialog.projectId}
          projectName={budgetDialog.projectName}
        />
      )}
    </div>
  );
};

export default ProjectCostsTab;
