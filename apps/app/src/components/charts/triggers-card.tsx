import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { useQuery } from "@tanstack/react-query";
import { ChartCard } from "@/components/charts/chart-card";
import { RankedList } from "@/components/charts/ranked-list";
import { runsByTriggerQueryOptions } from "@/hooks/api/use-analytics";
import type { Period } from "@/lib/charts";
import { formatRate } from "@/lib/charts";
import { triggerLabel } from "@/lib/status";

/** What starts the runs. */
export function TriggersCard({ period }: { period: Period }) {
  const query = useQuery(runsByTriggerQueryOptions(period));
  return (
    <ChartCard
      description="Finished runs by their trigger."
      height={200}
      query={query}
      title="What starts runs"
    >
      {(rows) => {
        const total = rows.reduce((sum, row) => sum + row.total, 0);
        return total > 0 ? (
          <RankedList
            label="Runs by trigger"
            rows={rows.map((row) => ({
              key: row.trigger_type,
              label: triggerLabel(row.trigger_type),
              note: formatRate((row.total / total) * 100),
              share: row.total / total,
              value: row.total.toLocaleString(),
            }))}
          />
        ) : (
          <ChartEmptyState message="No run finished in this period." />
        );
      }}
    </ChartCard>
  );
}
