import { Button } from "@setluca/ui/components/button";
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
    header: "Run ID",
    cell: ({ row }) => (
      <Button
        aria-label={`View run ${row.original.id}`}
        className="font-mono"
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
    header: "Kind",
    cell: ({ row }) => <RunKindBadge kind={row.original.kind} />,
  },
  {
    id: "target",
    header: "Target",
    cell: ({ row }) => <RunTargetLink run={row.original} />,
  },
  {
    accessorKey: "error",
    header: "Error",
    cell: ({ row }) => (
      <span className="line-clamp-1 text-sm">{row.original.error || "-"}</span>
    ),
  },
  {
    accessorKey: "attempt",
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
