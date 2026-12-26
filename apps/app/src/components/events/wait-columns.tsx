import { StatusBadge } from "@setluca/ui/components/status-badge";
import { toast } from "@setluca/ui/components/toast";
import { RelativeTime } from "@/components/common/relative-time";
import { createActionsColumn } from "@/components/tables/shared-columns";
import type { Wait } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { FileTextIcon, LinkSquareIcon } from "@/lib/icons";

const runId = (wait: Wait) =>
  wait.job_run_id || wait.pipeline_run_id || undefined;

async function copy(text: string, done: string) {
  try {
    await navigator.clipboard.writeText(text);
    toast.success(done);
  } catch {
    toast.error("Unable to copy. Your browser blocked the clipboard.");
  }
}

export const waitColumns: AppColumnDef<Wait>[] = [
  {
    accessorKey: "status",
    header: "Status",
    cell: ({ row }) => <StatusBadge status={row.original.status} />,
  },
  {
    accessorKey: "event_key",
    header: "Event key",
    cell: ({ row }) => (
      <span className="type-id line-clamp-1 max-w-[400px]">
        {row.original.event_key}
      </span>
    ),
  },
  {
    accessorKey: "source_type",
    header: "Source",
    cell: ({ row }) => (
      <span className="text-muted-foreground capitalize">
        {row.original.source_type.replaceAll("_", " ")}
      </span>
    ),
  },
  {
    accessorKey: "trigger_type",
    header: "Type",
    cell: ({ row }) => (
      <span className="text-muted-foreground capitalize">
        {row.original.trigger_type?.replaceAll("_", " ")}
      </span>
    ),
  },
  {
    accessorKey: "requested_at",
    header: "Waiting since",
    cell: ({ row }) => <RelativeTime value={row.original.requested_at} />,
  },
  createActionsColumn<Wait>([
    {
      label: "Copy event key",
      icon: FileTextIcon,
      onClick: (row) => copy(row.original.event_key, "Event key copied"),
    },
    {
      label: "Copy run ID",
      icon: LinkSquareIcon,
      isAvailable: (wait) => runId(wait) !== undefined,
      onClick: (row) => copy(runId(row.original) ?? "", "Run ID copied"),
    },
  ]),
];
