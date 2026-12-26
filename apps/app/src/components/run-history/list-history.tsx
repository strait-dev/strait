import { Skeleton } from "@setluca/ui/components/skeleton";
import { useQuery } from "@tanstack/react-query";
import { createContext, type ReactNode, use } from "react";
import { RelativeTime } from "@/components/common/relative-time";
import {
  type HistorySource,
  runHistoryQueryOptions,
} from "@/hooks/api/use-run-history";
import { formatRate, groupRuns, type HistoryRun, runNumbers } from "./history";
import { RunMarks } from "./run-marks";

/** How many marks fit a row. */
const SHOWN_MARKS = 20;

type ListHistory = {
  byOwner: ReadonlyMap<string, HistoryRun[]>;
  /** True when the read has every run there is, so that a row without one never ran. */
  isWhole: boolean;
  isPending: boolean;
};

const HistoryContext = createContext<ListHistory>({
  byOwner: new Map(),
  isPending: true,
  isWhole: false,
});

type RunHistoryProviderProps = {
  children: ReactNode;
  /** False until the table has its rows, which come first. */
  enabled: boolean;
  source: HistorySource;
};

/**
 * Reads the last runs of every row of a list in one request. The cells take them from here, so that only the cells
 * draw again when they come, and a list whose history fails still works.
 */
export function RunHistoryProvider({
  children,
  enabled,
  source,
}: RunHistoryProviderProps) {
  const { data, isPending } = useQuery({
    ...runHistoryQueryOptions(source),
    enabled,
    select: toListHistory,
  });
  return (
    <HistoryContext
      value={{
        byOwner: data?.byOwner ?? NO_RUNS,
        isWhole: data?.isWhole ?? false,
        isPending,
      }}
    >
      {children}
    </HistoryContext>
  );
}

const NO_RUNS: ReadonlyMap<string, HistoryRun[]> = new Map();

const toListHistory = (page: {
  hasMore: boolean;
  runs: (HistoryRun & { owner: string })[];
}) => ({ byOwner: groupRuns(page.runs), isWhole: !page.hasMore });

export function LastRunsCell({
  id,
  shown = SHOWN_MARKS,
}: {
  id: string;
  /** How many runs have room. */
  shown?: number;
}) {
  const { byOwner, isPending, isWhole } = use(HistoryContext);
  const runs = byOwner.get(id)?.slice(0, shown);
  if (runs) {
    return (
      <RunMarks
        className="h-7 justify-start"
        label={`Last ${runs.length} runs`}
        markClassName="w-2"
        runs={runs}
      />
    );
  }
  if (isPending) {
    return <Skeleton className="h-4 w-24" />;
  }
  // A row that is not in a part of the runs may have older ones, so it says nothing.
  return isWhole ? (
    <span className="text-muted-foreground text-xs">No runs yet</span>
  ) : null;
}

export function SuccessCell({ id }: { id: string }) {
  const { byOwner } = use(HistoryContext);
  const runs = byOwner.get(id)?.slice(0, SHOWN_MARKS);
  const numbers = runs ? runNumbers(runs) : undefined;
  if (numbers?.successRate == null) {
    return null;
  }
  return (
    <span className="whitespace-nowrap tabular-nums">
      {formatRate(numbers.successRate)}{" "}
      <span className="text-muted-foreground text-xs">
        {numbers.succeeded} of {numbers.succeeded + numbers.failed}
      </span>
    </span>
  );
}

export function LastRunCell({ id }: { id: string }) {
  const { byOwner } = use(HistoryContext);
  const last = byOwner.get(id)?.[0];
  return last ? <RelativeTime value={last.created_at} /> : null;
}
