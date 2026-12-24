import { Badge } from "@setluca/ui/components/badge";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { Link } from "@tanstack/react-router";
import { RelativeTime } from "@/components/common/relative-time";
import { RunKindBadge, RunTargetLink } from "@/components/runs/run-target";
import type { RunSummary } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { formatDuration } from "@/lib/format";
import { EyeIcon, RefreshIcon, XCircleIcon } from "@/lib/icons";
import { shortRunId } from "@/lib/run-id";
import { runEnded, shownStatus } from "@/lib/run-status";
import { triggerLabel } from "@/lib/status";
import { createActionsColumn, createSelectColumn } from "./shared-columns";

type RunColumnActions = {
  onView?: (run: RunSummary) => void;
  onReplay?: (run: RunSummary) => void;
  /** Whether the person may replay this run. */
  canReplay?: (run: RunSummary) => boolean;
  onCancel?: (run: RunSummary) => void;
};

export const createRunColumns = (
  actions: RunColumnActions = {}
): AppColumnDef<RunSummary>[] => [
  createSelectColumn<RunSummary>(),
  {
    accessorKey: "id",
    size: 130,
    header: "Run ID",
    cell: ({ row }) => (
      <Link
        className="font-mono text-xs hover:underline"
        params={{ id: row.original.id }}
        title={row.original.id}
        to="/app/runs/$id"
      >
        {shortRunId(row.original.id)}
      </Link>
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
    size: 190,
    header: "Target",
    cell: ({ row }) => <RunTargetLink run={row.original} />,
  },
  {
    accessorKey: "status",
    size: 120,
    header: "Status",
    cell: ({ row }) => <StatusBadge status={shownStatus(row.original)} />,
  },
  {
    id: "duration",
    size: 90,
    header: "Duration",
    cell: ({ row }) =>
      row.original.started_at && row.original.finished_at
        ? formatDuration(row.original.started_at, row.original.finished_at)
        : "-",
  },
  {
    accessorKey: "attempt",
    size: 80,
    header: "Attempt",
    cell: ({ row }) => row.original.attempt ?? "-",
  },
  {
    accessorKey: "triggered_by",
    size: 150,
    header: "Trigger",
    cell: ({ row }) => (
      <Badge variant="outline">{triggerLabel(row.original.triggered_by)}</Badge>
    ),
  },
  {
    accessorKey: "created_at",
    size: 120,
    header: "Started",
    cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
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
      icon: RefreshIcon,
      isAvailable: (run) =>
        runEnded(run.status) && (actions.canReplay?.(run) ?? true),
      onClick: (row) => actions.onReplay?.(row.original),
    },
    {
      label: "Cancel",
      hidden: !actions.onCancel,
      isAvailable: (run) => !runEnded(run.status),
      icon: XCircleIcon,
      onClick: (row) => actions.onCancel?.(row.original),
    },
  ]),
];
