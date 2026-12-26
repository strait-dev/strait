import { Button } from "@setluca/ui/components/button";
import { Nothing } from "@/components/common/nothing";
import { RelativeTime } from "@/components/common/relative-time";
import { RunKindBadge, RunTargetLink } from "@/components/runs/run-target";
import type { RunSummary } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { EyeIcon, RefreshIcon, TrashIcon } from "@/lib/icons";
import { shortRunId } from "@/lib/run-id";
import { createActionsColumn, createSelectColumn } from "./shared-columns";

type DlqColumnActions = {
  onView?: (run: RunSummary) => void;
  onReplay?: (run: RunSummary) => void;
  /** Whether the person may replay this run. */
  canReplay?: (run: RunSummary) => boolean;
  onPurge?: (run: RunSummary) => void;
  disabled?: boolean;
};

export const createDlqColumns = (
  actions: DlqColumnActions = {}
): AppColumnDef<RunSummary>[] => [
  createSelectColumn<RunSummary>(),
  {
    accessorKey: "id",
    size: 130,
    header: "Run ID",
    cell: ({ row }) => (
      <Button
        aria-label={`View run ${row.original.id}`}
        className="px-0 font-mono"
        disabled={actions.disabled}
        onClick={(event) => {
          event.stopPropagation();
          actions.onView?.(row.original);
        }}
        size="xs"
        title={row.original.id}
        variant="link"
      >
        {shortRunId(row.original.id)}
      </Button>
    ),
  },
  {
    accessorKey: "kind",
    size: 100,
    header: "Kind",
    cell: ({ row }) => <RunKindBadge kind={row.original.kind} />,
  },
  {
    id: "target",
    size: 180,
    header: "Target",
    cell: ({ row }) => <RunTargetLink run={row.original} />,
  },
  {
    accessorKey: "error",
    size: 280,
    header: "Error",
    cell: ({ row }) => (
      <span
        className="line-clamp-1 text-muted-foreground text-sm"
        title={row.original.error}
      >
        {row.original.error || <Nothing />}
      </span>
    ),
  },
  {
    accessorKey: "attempt",
    size: 90,
    header: "Attempts",
    cell: ({ row }) => (
      <span className="text-sm">
        {row.original.attempt === undefined
          ? "-"
          : `${row.original.attempt}/${row.original.max_attempts ?? "-"}`}
      </span>
    ),
  },
  {
    id: "failed_at",
    size: 120,
    header: "Failed at",
    cell: ({ row }) => (
      <RelativeTime
        value={row.original.finished_at ?? row.original.created_at}
      />
    ),
  },
  createActionsColumn<RunSummary>([
    {
      label: "View",
      icon: EyeIcon,
      onClick: (row) => actions.onView?.(row.original),
    },
    {
      label: "Replay",
      hidden: !actions.onReplay,
      isAvailable: (run) => actions.canReplay?.(run) ?? true,
      icon: RefreshIcon,
      onClick: (row) => actions.onReplay?.(row.original),
    },
    {
      label: "Purge",
      hidden: !actions.onPurge,
      icon: TrashIcon,
      onClick: (row) => actions.onPurge?.(row.original),
      variant: "destructive",
    },
  ]),
];
