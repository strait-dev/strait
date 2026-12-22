import { HugeiconsIcon } from "@hugeicons/react";
import { Badge } from "@setluca/ui/components/badge";
import { DropdownMenuItem } from "@setluca/ui/components/dropdown-menu";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { formatDistanceToNow } from "date-fns";

import { createActionsColumn } from "@/components/tables/shared-columns";
import type { Wait } from "@/hooks/api/types";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { FileTextIcon, LinkSquareIcon } from "@/lib/icons";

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
      <span className="line-clamp-1 max-w-[400px] font-mono text-sm">
        {row.original.event_key}
      </span>
    ),
  },
  {
    accessorKey: "source_type",
    header: "Source",
    cell: ({ row }) => (
      <Badge className="capitalize" variant="outline">
        {row.original.source_type}
      </Badge>
    ),
  },
  {
    accessorKey: "trigger_type",
    header: "Type",
    cell: ({ row }) => (
      <Badge className="capitalize" variant="outline">
        {row.original.trigger_type}
      </Badge>
    ),
  },
  {
    accessorKey: "requested_at",
    header: "Waiting since",
    cell: ({ row }) =>
      formatDistanceToNow(new Date(row.original.requested_at), {
        addSuffix: true,
      }),
  },
  createActionsColumn<Wait>([
    {
      label: "Copy event key",
      icon: FileTextIcon,
      render: (row) => (
        <DropdownMenuItem
          onClick={() => navigator.clipboard.writeText(row.original.event_key)}
        >
          <HugeiconsIcon className="mr-2 size-3.5" icon={FileTextIcon} />
          Copy event key
        </DropdownMenuItem>
      ),
    },
    {
      label: "Copy run ID",
      icon: LinkSquareIcon,
      render: (row) => (
        <DropdownMenuItem
          onClick={() =>
            navigator.clipboard.writeText(
              row.original.job_run_id ?? row.original.pipeline_run_id ?? ""
            )
          }
        >
          <HugeiconsIcon className="mr-2 size-3.5" icon={LinkSquareIcon} />
          Copy run ID
        </DropdownMenuItem>
      ),
    },
  ]),
];
