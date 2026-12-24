import { StatusBadge } from "@setluca/ui/components/status-badge";
import { RelativeTime } from "@/components/common/relative-time";
import type { RunSummary } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { shownStatus } from "@/lib/run-status";
import { LastRunCell, LastRunsCell, SuccessCell } from "./list-history";
import { RunDuration } from "./run-duration";
import { NamedTargetLink } from "./target-names";

/** Made once: a new cell function would draw every mark from scratch each time the page draws. */
const HISTORY_COLUMNS: AppColumnDef<{ id: string }>[] = [
  {
    id: "last_runs",
    size: 190,
    header: "Last runs",
    enableSorting: false,
    cell: ({ row }) => <LastRunsCell id={row.original.id} />,
  },
  {
    id: "success",
    size: 120,
    header: "Succeeded",
    enableSorting: false,
    cell: ({ row }) => <SuccessCell id={row.original.id} />,
  },
  {
    id: "last_run",
    size: 100,
    header: "Last run",
    enableSorting: false,
    cell: ({ row }) => <LastRunCell id={row.original.id} />,
  },
];

/** The marks alone, and fewer of them, for a list that has no room for more. */
const MARKS_COLUMN: AppColumnDef<{ id: string }> = {
  id: "last_runs",
  size: 140,
  header: "Last runs",
  enableSorting: false,
  cell: ({ row }) => <LastRunsCell id={row.original.id} shown={12} />,
};

type HistoryColumnsOptions = {
  /** The column that the history comes after. */
  after: string;
  /** Only the marks, for a list that has no room for the numbers. */
  marksOnly?: boolean;
  /** Settings that the page of the row has too, taken out to make room. */
  without?: string[];
};

/** The columns of a list with how each row is doing next to its name. */
export function withHistory<Row extends { id: string }>(
  columns: AppColumnDef<Row>[],
  { after, marksOnly = false, without = [] }: HistoryColumnsOptions
): AppColumnDef<Row>[] {
  const nameOf = (column: AppColumnDef<Row>) =>
    column.id ?? ("accessorKey" in column ? String(column.accessorKey) : "");
  // They read only the id, which every row has.
  const history = (marksOnly
    ? [MARKS_COLUMN]
    : HISTORY_COLUMNS) as unknown as AppColumnDef<Row>[];
  return columns.flatMap((column) => {
    const name = nameOf(column);
    if (without.includes(name)) {
      return [];
    }
    return name === after ? [column, ...history] : [column];
  });
}

const DURATION_COLUMN: Partial<AppColumnDef<RunSummary>> = {
  size: 160,
  cell: ({ row }) => <RunDuration run={row.original} />,
};

/** The columns of a table of runs, with the duration drawn as a bar. */
export const withDurationBars = (
  columns: AppColumnDef<RunSummary>[]
): AppColumnDef<RunSummary>[] =>
  columns.map((column) =>
    column.id === "duration"
      ? ({ ...column, ...DURATION_COLUMN } as AppColumnDef<RunSummary>)
      : column
  );

const TARGET_COLUMN: Partial<AppColumnDef<Pick<RunSummary, "target">>> = {
  size: 180,
  cell: ({ row }) => <NamedTargetLink run={row.original} />,
};

/** The columns of a table with the name of each target in place of its id. */
export const withTargetNames = <Row extends Pick<RunSummary, "target">>(
  columns: AppColumnDef<Row>[]
): AppColumnDef<Row>[] =>
  columns.map((column) =>
    column.id === "target"
      ? ({ ...column, ...TARGET_COLUMN } as unknown as AppColumnDef<Row>)
      : column
  );

const PHONE_COLUMN: AppColumnDef<RunSummary> = {
  id: "run",
  size: 220,
  header: "Run",
  cell: ({ row: { original: run } }) => (
    <div className="flex min-w-0 flex-col items-start gap-1">
      <NamedTargetLink run={run} />
      <span className="flex items-center gap-2 text-muted-foreground text-xs">
        <StatusBadge size="xs" status={shownStatus(run)} />
        <RelativeTime value={run.created_at} />
      </span>
    </div>
  ),
};

/** The columns of a table of runs on a phone: what ran, how it is and when, in one cell between the row's controls. */
export const withPhoneRun = (
  columns: AppColumnDef<RunSummary>[]
): AppColumnDef<RunSummary>[] =>
  columns.flatMap((column) => {
    if (column.id === "target") {
      return PHONE_COLUMN;
    }
    return column.id === "select" || column.id === "actions" ? column : [];
  });
