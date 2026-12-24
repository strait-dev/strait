import { Badge } from "@setluca/ui/components/badge";
import { Link } from "@tanstack/react-router";
import { RunTargetLink } from "@/components/runs/run-target";
import { CodeScheduleBadge } from "@/components/schedules/code-schedule";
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
    size: 200,
    header: "Name",
    cell: ({ row }) => (
      <span className="flex flex-wrap items-center gap-2">
        <Link
          className="hover:underline"
          params={{ id: row.original.id }}
          to="/app/schedules/$id"
        >
          {row.original.name}
        </Link>
        <CodeScheduleBadge schedule={row.original} />
      </span>
    ),
  },
  {
    id: "kind",
    size: 90,
    header: "Starts a",
    cell: ({ row }) => RUN_KIND_LABELS[row.original.target.kind],
  },
  {
    id: "target",
    size: 180,
    header: "Target",
    cell: ({ row }) => <RunTargetLink run={row.original} />,
  },
  {
    accessorKey: "cron",
    size: 120,
    header: "Cron",
    cell: ({ row }) => (
      <Badge className="font-mono" variant="secondary-light">
        {row.original.cron}
      </Badge>
    ),
  },
  {
    id: "status",
    size: 100,
    header: "Status",
    cell: ({ row }) => <ScheduleStatus schedule={row.original} />,
  },
  {
    accessorKey: "next_fire_at",
    size: 120,
    header: "Next fire",
    cell: ({ row }) => <NextFire schedule={row.original} />,
  },
  {
    id: "last_refusal",
    size: 140,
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
