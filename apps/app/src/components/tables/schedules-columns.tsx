import { Badge } from "@setluca/ui/components/badge";
import { Link } from "@tanstack/react-router";
import { RunTargetLink } from "@/components/runs/run-target";
import {
  LastRefusal,
  NextFire,
  ScheduleStatus,
} from "@/components/schedules/schedule-status";
import type { Schedule } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import {
  PauseActionIcon,
  PencilEditIcon,
  PlayActionIcon,
  TrashIcon,
} from "@/lib/icons";
import { RUN_KIND_LABELS } from "@/lib/status";
import { createActionsColumn } from "./shared-columns";

type ScheduleColumnActions = {
  /** Whether the person may start what the schedule starts. */
  canStart: (schedule: Schedule) => boolean;
  canStop: boolean;
  onDelete: (schedule: Schedule) => void;
  onEdit: (schedule: Schedule) => void;
  onPause: (schedule: Schedule) => void;
  onResume: (schedule: Schedule) => void;
};

export const createScheduleColumns = ({
  canStart,
  canStop,
  onDelete,
  onEdit,
  onPause,
  onResume,
}: ScheduleColumnActions): AppColumnDef<Schedule>[] => [
  {
    accessorKey: "name",
    header: "Name",
    cell: ({ row }) => (
      <Link
        className="hover:underline"
        params={{ id: row.original.id }}
        to="/app/schedules/$id"
      >
        {row.original.name}
      </Link>
    ),
  },
  {
    id: "kind",
    header: "Starts a",
    cell: ({ row }) => RUN_KIND_LABELS[row.original.target.kind],
  },
  {
    id: "target",
    header: "Target",
    cell: ({ row }) => <RunTargetLink run={row.original} />,
  },
  {
    accessorKey: "cron",
    header: "Cron",
    cell: ({ row }) => (
      <Badge mono size="xs" variant="secondary-light">
        {row.original.cron}
      </Badge>
    ),
  },
  {
    id: "status",
    header: "Status",
    cell: ({ row }) => <ScheduleStatus schedule={row.original} />,
  },
  {
    accessorKey: "next_fire_at",
    header: "Next fire",
    cell: ({ row }) => <NextFire schedule={row.original} />,
  },
  {
    id: "last_refusal",
    header: "Last refusal",
    cell: ({ row }) => (
      <span className="text-muted-foreground text-xs">
        <LastRefusal schedule={row.original} />
      </span>
    ),
  },
  createActionsColumn<Schedule>([
    {
      label: "Edit",
      icon: PencilEditIcon,
      isAvailable: canStart,
      onClick: (row) => onEdit(row.original),
    },
    {
      label: "Pause",
      hidden: !canStop,
      icon: PauseActionIcon,
      isAvailable: (schedule) => !schedule.paused_at,
      onClick: (row) => onPause(row.original),
    },
    {
      label: "Resume",
      icon: PlayActionIcon,
      isAvailable: (schedule) => !!schedule.paused_at && canStart(schedule),
      onClick: (row) => onResume(row.original),
    },
    {
      label: "Delete",
      hidden: !canStop,
      icon: TrashIcon,
      onClick: (row) => onDelete(row.original),
      variant: "destructive",
    },
  ]),
];
