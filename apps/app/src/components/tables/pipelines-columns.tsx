import { Badge } from "@setluca/ui/components/badge";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { RelativeTime } from "@/components/common/relative-time";
import type { Pipeline } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import {
  EyeIcon,
  PauseActionIcon,
  PlayActionIcon,
  TrashIcon,
} from "@/lib/icons";
import { createActionsColumn, createSelectColumn } from "./shared-columns";

type PipelineColumnActions = {
  onView?: (pipeline: Pipeline) => void;
  onTrigger?: (pipeline: Pipeline) => void;
  onPauseResume?: (pipeline: Pipeline) => void;
  onDelete?: (pipeline: Pipeline) => void;
};

export const createPipelineColumns = (
  actions: PipelineColumnActions = {}
): AppColumnDef<Pipeline>[] => [
  createSelectColumn<Pipeline>(),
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
        status={row.original.enabled ? "enabled" : "paused"}
      />
    ),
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
  createActionsColumn<Pipeline>([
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
      label: "Pause",
      hidden: !actions.onPauseResume,
      icon: PauseActionIcon,
      isAvailable: (pipeline) => pipeline.enabled,
      onClick: (row) => actions.onPauseResume?.(row.original),
    },
    {
      label: "Resume",
      hidden: !actions.onPauseResume,
      icon: PlayActionIcon,
      isAvailable: (pipeline) => !pipeline.enabled,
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
