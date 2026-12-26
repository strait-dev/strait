import { Badge } from "@setluca/ui/components/badge";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { RelativeTime } from "@/components/common/relative-time";
import type { Job } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import {
  EyeIcon,
  PauseActionIcon,
  PencilEditIcon,
  PlayActionIcon,
  TrashIcon,
} from "@/lib/icons";
import { createActionsColumn, createSelectColumn } from "./shared-columns";

type JobColumnActions = {
  onView?: (job: Job) => void;
  onEdit?: (job: Job) => void;
  onTrigger?: (job: Job) => void;
  onPauseResume?: (job: Job) => void;
  onDelete?: (job: Job) => void;
};

export const createJobColumns = (
  actions: JobColumnActions = {}
): AppColumnDef<Job>[] => [
  createSelectColumn<Job>(),
  {
    accessorKey: "name",
    size: 320,
    header: "Name",
    cell: ({ row }) => (
      <div className="flex flex-col gap-0.5">
        <span className="font-medium">{row.original.name}</span>
        {row.original.description && (
          <span className="text-muted-foreground text-xs">
            {row.original.description}
          </span>
        )}
      </div>
    ),
  },
  {
    accessorKey: "enabled",
    size: 110,
    header: "Status",
    cell: ({ row }) => (
      <StatusBadge
        showDot
        status={
          row.original.paused_at || !row.original.enabled ? "paused" : "enabled"
        }
      />
    ),
  },
  {
    accessorKey: "max_attempts",
    size: 110,
    header: "Max attempts",
  },
  {
    accessorKey: "version",
    size: 90,
    header: "Version",
    cell: ({ row }) => (
      <Badge className="font-mono" variant="secondary-light">
        v{row.original.version}
      </Badge>
    ),
  },
  {
    accessorKey: "updated_at",
    size: 120,
    header: "Last updated",
    cell: ({ row }) => <RelativeTime value={row.original.updated_at} />,
  },
  createActionsColumn<Job>([
    {
      label: "View",
      icon: EyeIcon,
      onClick: (row) => actions.onView?.(row.original),
    },
    {
      label: "Trigger",
      hidden: !actions.onTrigger,
      icon: PlayActionIcon,
      onClick: (row) => actions.onTrigger?.(row.original),
    },
    {
      label: "Edit",
      hidden: !actions.onEdit,
      icon: PencilEditIcon,
      onClick: (row) => actions.onEdit?.(row.original),
    },
    {
      label: "Pause",
      hidden: !actions.onPauseResume,
      icon: PauseActionIcon,
      isAvailable: (job) => !job.paused_at && job.enabled,
      onClick: (row) => actions.onPauseResume?.(row.original),
    },
    {
      label: "Resume",
      hidden: !actions.onPauseResume,
      icon: PlayActionIcon,
      isAvailable: (job) => !!job.paused_at || !job.enabled,
      onClick: (row) => actions.onPauseResume?.(row.original),
    },
    {
      label: "Delete",
      hidden: !actions.onDelete,
      icon: TrashIcon,
      onClick: (row) => actions.onDelete?.(row.original),
      variant: "destructive",
    },
  ]),
];
