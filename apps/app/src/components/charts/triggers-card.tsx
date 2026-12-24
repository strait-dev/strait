import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { useQuery } from "@tanstack/react-query";
import { ChartCard } from "@/components/charts/chart-card";
import { RankedList } from "@/components/charts/ranked-list";
import { runsByTriggerQueryOptions } from "@/hooks/api/use-analytics";
import type { Period } from "@/lib/charts";
import { formatRate } from "@/lib/charts";

const TRIGGER_LABELS = new Map([
  ["manual", "API or dashboard"],
  ["cron", "Schedule"],
  ["event", "Event"],
  ["spawn", "Another run"],
  ["pipeline", "Pipeline"],
  ["retry", "Retry"],
  ["debounce", "Debounce"],
  ["replay", "Replay"],
]);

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
              label:
                TRIGGER_LABELS.get(row.trigger_type) ??
                (row.trigger_type || "Not known"),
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
