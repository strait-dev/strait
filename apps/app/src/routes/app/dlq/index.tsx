import { HugeiconsIcon } from "@hugeicons/react";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from "@setluca/ui/components/alert-dialog";
import { Button } from "@setluca/ui/components/button";
import {
  DataGrid,
  DataGridContainer,
  DataGridScrollArea,
  DataGridTable,
} from "@setluca/ui/components/data-grid";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import { FacetedStatusFilter } from "@/components/common/faceted-status-filter";
import NoProjectState from "@/components/common/no-project-state";
import { PageHeading } from "@/components/common/page-heading";
import { SearchField } from "@/components/common/search-field";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import RunDetailSheet from "@/components/dashboard/run-detail-sheet";
import { useRunTargetNames } from "@/components/dashboard/use-run-target-names";
import {
  withPhoneRun,
  withTargetNames,
} from "@/components/run-history/columns";
import { TargetNames } from "@/components/run-history/target-names";
import { createDlqColumns } from "@/components/tables/dlq-columns";
import {
  getResourceTableInitialState,
  RESOURCE_TABLE_CLASS_NAMES,
} from "@/components/tables/resource-table";
import { TableEmpty } from "@/components/tables/table-empty";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse, RunSummary } from "@/hooks/api/types";
import {
  dlqQueryOptions,
  useBulkPurgeDlq,
  useBulkReplayDlq,
  usePurgeDlqItem,
} from "@/hooks/api/use-dlq";
import { useReplayRun } from "@/hooks/api/use-runs";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { useIsPhone } from "@/hooks/use-is-phone";
import { capitalize } from "@/lib/format";
import { AlertIcon, RefreshIcon, TrashIcon } from "@/lib/icons";
import {
  canReplayRun,
  dlqResourcePermissions,
} from "@/lib/resource-permissions";
import { seo } from "@/lib/seo";
import { DLQ_ERROR_TYPES } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

const searchArraySchema = z.preprocess(
  (value) => (typeof value === "string" ? [value] : value),
  z.array(z.string()).optional()
);

export const searchSchema = z.object({
  query: z.string().optional(),
  errorType: searchArraySchema,
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

const EMPTY_ARRAY: never[] = [];

export const Route = createFileRoute("/app/dlq/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    limit: search.perPage ?? 20,
    cursor: search.cursor,
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await context.queryClient.ensureQueryData(
        dlqQueryOptions({ limit: deps.limit, cursor: deps.cursor })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Dead letters" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: DlqPage,
});

function DlqPage() {
  usePageEvent("dlq_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate
  );
  const { data } = useQuery({
    ...dlqQueryOptions({
      limit: pagination.perPage,
      cursor: pagination.cursor,
    }),
    enabled: hasProject,
  });

  const [rowSelection, setRowSelection] = useState<Record<string, true>>({});
  const [selectedRun, setSelectedRun] = useState<RunSummary | null>(null);
  const [sheetOpen, setSheetOpen] = useState(false);
  const [purgeTarget, setPurgeTarget] = useState<string[] | null>(null);

  const bulkReplay = useBulkReplayDlq();
  const bulkPurge = useBulkPurgeDlq();
  const replayRun = useReplayRun();
  const purgeDlqItem = usePurgeDlqItem();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const actionPermissions = dlqResourcePermissions(permissions);

  const isPhone = useIsPhone();
  const nameOf = useRunTargetNames();
  const typed = data as PaginatedResponse<RunSummary> | undefined;
  const apiData = hasProject ? (typed?.data ?? EMPTY_ARRAY) : EMPTY_ARRAY;
  const selectedErrorTypes = search.errorType ?? EMPTY_ARRAY;

  const filteredData = (() => {
    let runs = apiData;
    const query = search.query?.trim().toLowerCase();
    if (query) {
      runs = runs.filter((run) =>
        [
          run.id,
          run.kind,
          run.target.id,
          nameOf(run.target),
          run.error,
          run.failure_reason,
          run.status,
          run.triggered_by,
        ]
          .filter(Boolean)
          .some((value) => value?.toLowerCase().includes(query))
      );
    }
    if (selectedErrorTypes.length === 0) {
      return runs;
    }
    return runs.filter((run) =>
      selectedErrorTypes.some((errorType) =>
        [run.error, run.failure_reason]
          .filter(Boolean)
          .some((value) => value?.toLowerCase().includes(errorType))
      )
    );
  })();
  const tableData = useHydratedTableData(filteredData);

  const columns = withTargetNames(
    createDlqColumns({
      onView: (run) => {
        setSelectedRun(run);
        setSheetOpen(true);
      },
      canReplay: (run) => canReplayRun(permissions, run),
      onReplay: (run) => replayRun.mutate({ run_id: run.id }),
      onPurge: actionPermissions.canPurge
        ? (run) => setPurgeTarget([run.id])
        : undefined,
      disabled: !tableData.isHydrated,
    })
  );
  const table = useAppReactTable({
    data: tableData.data,
    columns: isPhone ? withPhoneRun(columns) : columns,
    manualPagination: true,
    enableRowSelection: true,
    initialState: getResourceTableInitialState(),
    onRowSelectionChange: setRowSelection,
    state: { rowSelection },
    getRowId: (row) => row.id,
  });

  const selectedIds = Object.keys(rowSelection).filter(
    (id) => rowSelection[id]
  );
  const hasSelection = selectedIds.length > 0;

  const handleBulkReplay = () => {
    if (selectedIds.length === 0) {
      return;
    }
    bulkReplay.mutate({ ids: selectedIds });
  };

  const allDlqIds = filteredData.map((r) => r.id);
  const handleReplayAll = () => {
    if (allDlqIds.length === 0) {
      return;
    }
    bulkReplay.mutate({ ids: allDlqIds });
  };

  function handleErrorTypeFiltersChange(errorTypes: string[]) {
    navigate({
      search: (prev) => ({
        ...prev,
        errorType: errorTypes.length > 0 ? errorTypes : undefined,
        cursor: undefined,
      }),
    });
  }

  const totalCount = filteredData.length;

  const emptyState = hasProject ? (
    <TableEmpty
      description="A run that failed for good shows up here, to replay or to purge."
      docs={{
        label: "How failed runs are handled",
        path: "/guides/handle-failed-runs",
      }}
      icon={AlertIcon}
      onClearFilters={
        search.query || selectedErrorTypes.length > 0
          ? () =>
              navigate({
                search: (prev) => ({
                  ...prev,
                  query: undefined,
                  errorType: undefined,
                  cursor: undefined,
                }),
              })
          : undefined
      }
      title="No dead letters"
    />
  ) : (
    <NoProjectState user={session.user} />
  );

  return (
    <Shell>
      <PageHeading
        description="Runs that failed for good. Replay them, or purge them."
        title="Dead letters"
      />
      <div className="flex flex-wrap items-center gap-3">
        <SearchField
          onQueryChange={(query) =>
            navigate({
              search: (prev) => ({ ...prev, query, cursor: undefined }),
            })
          }
          placeholder="Search dead letters"
          query={search.query}
        />

        <FacetedStatusFilter
          field="errorType"
          label="Reason"
          onChange={handleErrorTypeFiltersChange}
          options={DLQ_ERROR_TYPES.map((errorType) => ({
            label: capitalize(errorType.replaceAll("_", " ")),
            value: errorType,
          }))}
          values={selectedErrorTypes}
        />

        {hasSelection ? (
          <div className="ml-auto flex flex-wrap items-center gap-2">
            {actionPermissions.canReplayMany ? (
              <Button
                disabled={bulkReplay.isPending}
                onClick={handleBulkReplay}
                variant="outline"
              >
                <HugeiconsIcon className="size-4" icon={RefreshIcon} />
                Replay selected ({selectedIds.length})
              </Button>
            ) : null}
            {actionPermissions.canPurge ? (
              <Button
                disabled={bulkPurge.isPending}
                onClick={() => setPurgeTarget(selectedIds)}
                variant="destructive"
              >
                <HugeiconsIcon className="size-4" icon={TrashIcon} />
                Purge selected ({selectedIds.length})
              </Button>
            ) : null}
          </div>
        ) : (
          actionPermissions.canReplayMany &&
          totalCount > 0 && (
            <AlertDialog>
              <AlertDialogTrigger
                render={
                  <Button
                    className="ml-auto"
                    disabled={bulkReplay.isPending}
                    variant="outline"
                  >
                    <HugeiconsIcon className="size-4" icon={RefreshIcon} />
                    Replay all ({totalCount})
                  </Button>
                }
              />
              <AlertDialogContent>
                <AlertDialogHeader>
                  <AlertDialogTitle>
                    Replay {totalCount} dead letter
                    {totalCount === 1 ? "" : "s"}?
                  </AlertDialogTitle>
                  <AlertDialogDescription>
                    Starts a new run from the beginning for each run on this
                    page. What made them fail may make them fail again.
                  </AlertDialogDescription>
                </AlertDialogHeader>
                <AlertDialogFooter>
                  <AlertDialogCancel>Cancel</AlertDialogCancel>
                  <AlertDialogAction onClick={handleReplayAll}>
                    Replay all
                  </AlertDialogAction>
                </AlertDialogFooter>
              </AlertDialogContent>
            </AlertDialog>
          )
        )}
      </div>

      <section aria-label="Dead letters">
        <TargetNames kinds={[...new Set(apiData.map(({ kind }) => kind))]}>
          <DataGrid
            emptyMessage={emptyState}
            loading={tableData.isLoading}
            onRowClick={(run) => {
              setSelectedRun(run);
              setSheetOpen(true);
            }}
            recordCount={
              tableData.isHydrated ? table.getRowModel().rows.length : 0
            }
            table={table}
            tableClassNames={RESOURCE_TABLE_CLASS_NAMES}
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
        </TargetNames>
      </section>

      <AlertDialog
        onOpenChange={(open) => {
          if (!open) {
            setPurgeTarget(null);
          }
        }}
        open={!!purgeTarget}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              Purge {purgeTarget?.length} dead letter
              {purgeTarget?.length === 1 ? "" : "s"}?
            </AlertDialogTitle>
            <AlertDialogDescription>
              This deletes the run for good. It can no longer be read or
              replayed.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                if (purgeTarget?.length === 1) {
                  purgeDlqItem.mutate({ id: purgeTarget[0] });
                } else if (purgeTarget) {
                  bulkPurge.mutate({ ids: purgeTarget });
                }
                setPurgeTarget(null);
                setRowSelection({});
              }}
              variant="destructive"
            >
              Purge
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <RunDetailSheet
        onOpenChange={setSheetOpen}
        open={sheetOpen}
        permissions={permissions}
        run={selectedRun}
      />
    </Shell>
  );
}
