import { HugeiconsIcon } from "@hugeicons/react";
import {
  DataGrid,
  DataGridContainer,
  DataGridScrollArea,
  DataGridTable,
} from "@strait/ui/components/data-grid";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@strait/ui/components/empty";
import { Shell } from "@strait/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import {
  getCoreRowModel,
  getFilteredRowModel,
  getSortedRowModel,
} from "@tanstack/react-table";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import { FacetedStatusFilter } from "@/components/common/faceted-status-filter";
import NoProjectState from "@/components/common/no-project-state";
import { SearchField } from "@/components/common/search-field";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { waitColumns } from "@/components/events/wait-columns";
import WaitDetail from "@/components/events/wait-detail";
import { RESOURCE_TABLE_EMPTY_CLASS_NAME } from "@/components/tables/resource-table";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse, Wait } from "@/hooks/api/types";
import { waitsQueryOptions } from "@/hooks/api/use-waits";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { ClockIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import { WAIT_STATUSES } from "@/lib/status";
import { useInteractiveRowClickGuard } from "@/lib/table-interactions";
import type { AppRouteContext } from "@/routes/app/layout";

const searchArraySchema = z.preprocess(
  (value) => (typeof value === "string" ? [value] : value),
  z.array(z.string()).optional()
);

export const searchSchema = z.object({
  query: z.string().optional(),
  statuses: searchArraySchema,
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/waits/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    limit: search.perPage ?? 50,
    cursor: search.cursor,
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await context.queryClient.ensureQueryData(
        waitsQueryOptions({ limit: deps.limit, cursor: deps.cursor })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Waits" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: WaitsPage,
});

const EMPTY_ARRAY: never[] = [];

function WaitsPage() {
  const rowClickGuard = useInteractiveRowClickGuard();
  usePageEvent("waits_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate,
    { defaultPerPage: 50 }
  );
  const { data } = useQuery({
    ...waitsQueryOptions({
      limit: pagination.perPage,
      cursor: pagination.cursor,
    }),
    enabled: hasProject,
  });

  const [expandedId, setExpandedId] = useState<string | null>(null);

  const typed = data as PaginatedResponse<Wait> | undefined;

  const selectedStatuses = (search.statuses ?? EMPTY_ARRAY) as string[];
  const waits = (hasProject ? (typed?.data ?? []) : []).filter(
    (wait) =>
      selectedStatuses.length === 0 || selectedStatuses.includes(wait.status)
  );
  const tableData = useHydratedTableData(waits);

  const table = useAppReactTable({
    data: tableData.data,
    columns: waitColumns,
    getCoreRowModel: getCoreRowModel(),
    getFilteredRowModel: getFilteredRowModel(),
    getSortedRowModel: getSortedRowModel(),
    manualPagination: true,
    state: { globalFilter: search.query ?? "" },
    onGlobalFilterChange: (query) =>
      navigate({
        search: (prev) => ({
          ...prev,
          query: query || undefined,
          cursor: undefined,
        }),
      }),
    getRowId: (row) => row.id,
  });

  function handleStatusFiltersChange(statuses: string[]) {
    navigate({
      search: (prev) => ({
        ...prev,
        statuses: statuses.length > 0 ? statuses : undefined,
        cursor: undefined,
      }),
    });
  }

  function handleRowClick(wait: Wait) {
    setExpandedId((prev) => (prev === wait.id ? null : wait.id));
  }

  const emptyState = hasProject ? (
    <Empty className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg">
          <HugeiconsIcon
            className="size-6 text-muted-foreground"
            icon={ClockIcon}
          />
        </EmptyMedia>
        <EmptyTitle>No waits</EmptyTitle>
        <EmptyDescription>
          A run that waits for an event shows up here, with the key it waits
          for.
        </EmptyDescription>
      </EmptyHeader>
    </Empty>
  ) : (
    <NoProjectState user={session.user} />
  );

  return (
    <Shell>
      <h1 className="sr-only">Waits</h1>
      <div className="flex items-center gap-3 pb-2.5">
        <SearchField
          onQueryChange={(query) =>
            navigate({
              search: (prev) => ({ ...prev, query, cursor: undefined }),
            })
          }
          placeholder="Search waits"
          query={search.query}
        />

        <FacetedStatusFilter
          onChange={handleStatusFiltersChange}
          options={WAIT_STATUSES.map((status) => ({
            label: status,
            value: status,
          }))}
          values={selectedStatuses}
        />
      </div>

      <section aria-label="Waits" onClickCapture={rowClickGuard.onClickCapture}>
        <DataGrid
          emptyMessage={emptyState}
          loading={tableData.isLoading}
          onRowClick={rowClickGuard.guardRowClick(handleRowClick)}
          recordCount={
            tableData.isHydrated ? table.getRowModel().rows.length : 0
          }
          table={table}
          tableClassNames={{ base: "min-w-[1200px]" }}
        >
          <DataGridContainer>
            <DataGridScrollArea>
              <DataGridTable />
            </DataGridScrollArea>
          </DataGridContainer>
          <CursorPagination
            cursor={{
              pageSize: pagination.perPage,
              hasMore: typed?.has_more ?? false,
              canGoBack: pagination.canGoBack,
              onNext: () => {
                if (typed?.next_cursor) {
                  pagination.goNext(typed.next_cursor);
                }
              },
              onPrev: pagination.goPrev,
              onPageSizeChange: pagination.setPerPage,
            }}
            table={table}
          />
        </DataGrid>
      </section>

      {/* Expanded detail */}
      {expandedId && (
        <WaitDetail
          onClose={() => setExpandedId(null)}
          wait={waits.find((wait) => wait.id === expandedId) ?? null}
        />
      )}
    </Shell>
  );
}
