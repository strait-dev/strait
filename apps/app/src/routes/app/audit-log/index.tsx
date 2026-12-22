import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { AuditEventSheet } from "@/components/audit/audit-event-sheet";
import { AuditCheckResult } from "@/components/audit/check-audit-log";
import ErrorComponent from "@/components/common/error-component";
import { ListFooter } from "@/components/common/list-footer";
import NoProjectState from "@/components/common/no-project-state";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  type AuditEvent,
  auditEventsQueryOptions,
  useCheckAuditLog,
  useExportAuditLog,
} from "@/hooks/api/use-audit-log";
import { membersQueryOptions } from "@/hooks/auth/use-member";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import {
  AUDIT_PERIODS,
  AUDIT_RESOURCES,
  auditActor,
  DEFAULT_AUDIT_PERIOD,
} from "@/lib/audit-log";
import { AuditIcon, DownloadIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_PAGE = 20;

const searchSchema = z.object({
  cursor: z.string().optional(),
  days: z.coerce.number().int().min(1).max(90).optional().catch(undefined),
  perPage: z.coerce.number().optional(),
  person: z.string().optional(),
  resource: z.string().optional(),
});

type AuditPageSearch = z.infer<typeof searchSchema>;

const auditQuery = (search: AuditPageSearch) =>
  auditEventsQueryOptions({
    cursor: search.cursor,
    days: search.days ?? DEFAULT_AUDIT_PERIOD,
    limit: search.perPage ?? DEFAULT_PAGE,
    person: search.person,
    resource: search.resource,
  });

export const Route = createFileRoute("/app/audit-log/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => search,
  loader: async ({ context, deps }) => {
    const { queryClient, session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await queryClient.ensureQueryData(auditQuery(deps));
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Audit log" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: AuditLogPage,
});

function auditColumns(people: Map<string, string>): AppColumnDef<AuditEvent>[] {
  return [
    {
      accessorKey: "created_at",
      header: "When",
      cell: ({ row }) => <RelativeTime value={row.original.created_at} />,
    },
    {
      id: "who",
      header: "Who",
      cell: ({ row }) => {
        const actor = auditActor(row.original, people);
        return (
          <span className="block truncate" title={actor}>
            {actor}
          </span>
        );
      },
    },
    {
      accessorKey: "action",
      header: "Action",
      size: 220,
      cell: ({ row }) => (
        <span className="break-all font-mono text-xs">
          {row.original.action}
        </span>
      ),
    },
    {
      accessorKey: "resource_id",
      header: "On",
      size: 260,
      cell: ({ row }) => (
        <span
          className="block truncate font-mono text-muted-foreground text-xs"
          title={row.original.resource_id}
        >
          {row.original.resource_id || row.original.resource_type}
        </span>
      ),
    },
    {
      accessorKey: "remote_ip",
      header: "Address",
      cell: ({ row }) => (
        <span className="font-mono text-xs">
          {row.original.remote_ip || "-"}
        </span>
      ),
    },
  ];
}

function AuditLogPage() {
  usePageEvent("audit_log_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const isHydrated = useIsHydrated();
  const pagination = useCursorPagination(search, navigate);
  const exportLog = useExportAuditLog();
  const check = useCheckAuditLog();
  const [shown, setShown] = useState<AuditEvent | null>(null);
  const organizationId = session.user.defaultOrganizationId ?? "";
  const { data: members } = useQuery({
    ...membersQueryOptions({ organizationId }),
    enabled: !!organizationId,
    throwOnError: false,
  });
  const { data } = useQuery({
    ...auditQuery(search),
    enabled: hasProject,
  }) as { data: PaginatedResponse<AuditEvent> | undefined };

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="Who changed what in this project, and when."
          title="Audit log"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const people = new Map(
    members?.map((member) => [member.userId, member.name || member.email])
  );
  const days = search.days ?? DEFAULT_AUDIT_PERIOD;
  const filter = (change: Partial<AuditPageSearch>) =>
    navigate({ search: (prev) => ({ ...prev, ...change, cursor: undefined }) });

  return (
    <Shell>
      <PageHeading
        actions={
          <>
            <Button
              disabled={!isHydrated || check.isPending}
              onClick={() => check.mutate()}
              variant="outline"
            >
              {check.isPending ? "Checking…" : "Check the log"}
            </Button>
            <Button
              disabled={!isHydrated || exportLog.isPending}
              onClick={() =>
                exportLog.mutate({
                  days,
                  person: search.person,
                  resource: search.resource,
                })
              }
              variant="outline"
            >
              <HugeiconsIcon className="size-4" icon={DownloadIcon} />
              {exportLog.isPending ? "Exporting…" : "Export CSV"}
            </Button>
          </>
        }
        description="Who changed what in this project, and when."
        title="Audit log"
      />
      <div className="flex flex-wrap items-center gap-3 pb-2.5">
        <NativeSelect
          aria-label="Period"
          disabled={!isHydrated}
          onChange={(event) => filter({ days: Number(event.target.value) })}
          value={String(days)}
        >
          {AUDIT_PERIODS.map((period) => (
            <NativeSelectOption key={period} value={String(period)}>
              {period === 1 ? "Last day" : `Last ${period} days`}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        <NativeSelect
          aria-label="Person"
          disabled={!isHydrated}
          onChange={(event) =>
            filter({ person: event.target.value || undefined })
          }
          value={search.person ?? ""}
        >
          <NativeSelectOption value="">Everyone</NativeSelectOption>
          {[...people].map(([id, name]) => (
            <NativeSelectOption key={id} value={id}>
              {name}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        <NativeSelect
          aria-label="Kind"
          disabled={!isHydrated}
          onChange={(event) =>
            filter({ resource: event.target.value || undefined })
          }
          value={search.resource ?? ""}
        >
          <NativeSelectOption value="">Everything</NativeSelectOption>
          {Object.entries(AUDIT_RESOURCES).map(([type, label]) => (
            <NativeSelectOption key={type} value={type}>
              {label}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </div>
      {check.data ? (
        <div className="pb-3">
          <AuditCheckResult check={check.data} />
        </div>
      ) : null}
      <ResourceGrid
        columns={auditColumns(people)}
        empty={{
          icon: AuditIcon,
          title: "Nothing found",
          description: "No change matches these filters.",
        }}
        footer={<ListFooter page={data} pagination={pagination} />}
        label="Audit log"
        onRowClick={setShown}
        rows={data?.data ?? []}
      />
      <AuditEventSheet
        event={shown}
        onClose={() => setShown(null)}
        people={people}
      />
    </Shell>
  );
}
