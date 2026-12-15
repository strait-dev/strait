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
} from "@strait/ui/components/alert-dialog";
import { Button } from "@strait/ui/components/button";
import {
  DataGrid,
  DataGridContainer,
  DataGridScrollArea,
  DataGridSelectionBar,
  DataGridTable,
} from "@strait/ui/components/data-grid";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@strait/ui/components/empty";
import { InputWithStartIcon } from "@strait/ui/components/input-with-start-icon";
import { Shell } from "@strait/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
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
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import PipelineDetailSheet from "@/components/dashboard/pipeline-detail-sheet";
import PipelineFormDialog from "@/components/pipelines/pipeline-form-dialog";
import { createPipelineColumns } from "@/components/tables/pipelines-columns";
import {
  getResourceTableInitialState,
  RESOURCE_TABLE_CLASS_NAMES,
  RESOURCE_TABLE_EMPTY_CLASS_NAME,
} from "@/components/tables/resource-table";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse, Pipeline } from "@/hooks/api/types";
import {
  pipelinesQueryOptions,
  useDeletePipeline,
  usePausePipeline,
  useResumePipeline,
  useTriggerPipeline,
} from "@/hooks/api/use-pipelines";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import { usePermissionGatedCreateQuery } from "@/hooks/use-permission-gated-create-query";
import {
  EyeIcon,
  PauseActionIcon,
  PipelineIcon,
  PlayActionIcon,
  PlusIcon,
  SearchIcon,
  TrashIcon,
} from "@/lib/icons";
import { pipelineResourcePermissions } from "@/lib/resource-permissions";
import { seo } from "@/lib/seo";
import { ENABLED_STATUS_OPTIONS } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

const searchArraySchema = z.preprocess(
  (value) => (typeof value === "string" ? [value] : value),
  z.array(z.string()).optional()
);

const createSearchSchema = z.preprocess(
  (value) => (value == null ? undefined : String(value)),
  z.string().optional()
);

export const searchSchema = z.object({
  query: z.string().optional(),
  status: searchArraySchema,
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
  create: createSearchSchema,
});

const EMPTY_ARRAY: never[] = [];

export const Route = createFileRoute("/app/pipelines/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    limit: search.perPage ?? 20,
    cursor: search.cursor,
    query: search.query,
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await context.queryClient.ensureQueryData(
        pipelinesQueryOptions({
          limit: deps.limit,
          cursor: deps.cursor,
          search: deps.query,
        })
      );
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Pipelines" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: PipelinesPage,
});

function PipelinesPage() {
  usePageEvent("pipelines_list_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate
  );
  const { data } = useQuery({
    ...pipelinesQueryOptions({
      limit: pagination.perPage,
      cursor: pagination.cursor,
      search: search.query,
    }),
    enabled: hasProject,
  });
  const [selectedPipeline, setSelectedPipeline] = useState<Pipeline | null>(
    null
  );
  const [sheetOpen, setSheetOpen] = useState(false);
  const [formOpen, setFormOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<Pipeline | null>(null);
  const triggerPipeline = useTriggerPipeline();
  const pausePipeline = usePausePipeline();
  const resumePipeline = useResumePipeline();
  const deletePipeline = useDeletePipeline();
  const { isHydrated: permissionsHydrated, permissions } =
    useProjectPermissions(session.user.activeProjectId);
  const actionPermissions = pipelineResourcePermissions(permissions);

  const openCreateDialog = () => {
    setFormOpen(true);
  };

  usePermissionGatedCreateQuery({
    canCreate: actionPermissions.canCreate,
    create: search.create,
    isReady: permissionsHydrated,
    navigate,
    openCreateDialog,
  });

  const selectedStatuses = search.status ?? EMPTY_ARRAY;

  const [rowSelection, setRowSelection] = useState<Record<string, boolean>>({});
  const typed = data as PaginatedResponse<Pipeline> | undefined;

  const filteredData = (() => {
    let pipelines = hasProject ? (typed?.data ?? []) : [];
    const query = search.query?.trim().toLowerCase();
    if (query) {
      pipelines = pipelines.filter((pipeline) =>
        [pipeline.name, pipeline.slug, pipeline.description]
          .filter(Boolean)
          .some((value) => value?.toLowerCase().includes(query))
      );
    }
    if (selectedStatuses.length === 0) {
      return pipelines;
    }
    return pipelines.filter((pipeline) => {
      if (selectedStatuses.includes("Enabled") && pipeline.enabled) {
        return true;
      }
      if (selectedStatuses.includes("Disabled") && !pipeline.enabled) {
        return true;
      }
      return false;
    });
  })();
  const tableData = useHydratedTableData(filteredData);

  const table = useAppReactTable({
    data: tableData.data,
    columns: createPipelineColumns({
      onView: (pipeline) => {
        setSelectedPipeline(pipeline);
        setSheetOpen(true);
      },
      onTrigger: actionPermissions.canTrigger
        ? (pipeline) => triggerPipeline.mutate({ pipelineId: pipeline.id })
        : undefined,
      onPauseResume: actionPermissions.canPauseResume
        ? (pipeline) => {
            if (pipeline.enabled) {
              pausePipeline.mutate({ pipelineId: pipeline.id });
            } else {
              resumePipeline.mutate({ pipelineId: pipeline.id });
            }
          }
        : undefined,
      onDelete: actionPermissions.canDelete
        ? (pipeline) => setDeleteTarget(pipeline)
        : undefined,
    }),
    getCoreRowModel: getCoreRowModel(),
    getFilteredRowModel: getFilteredRowModel(),
    getSortedRowModel: getSortedRowModel(),
    manualPagination: true,
    enableRowSelection: true,
    initialState: getResourceTableInitialState(),
    onRowSelectionChange: setRowSelection,
    state: { globalFilter: search.query ?? "", rowSelection },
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

  const selectedIds = Object.keys(rowSelection).filter(
    (id) => rowSelection[id]
  );

  function handleStatusFiltersChange(statuses: string[]) {
    navigate({
      search: (prev) => ({
        ...prev,
        status: statuses.length > 0 ? statuses : undefined,
        cursor: undefined,
      }),
    });
  }

  function handleRowClick(pipeline: Pipeline) {
    setSelectedPipeline(pipeline);
    setSheetOpen(true);
  }

  const emptyState = hasProject ? (
    <Empty className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg">
          <HugeiconsIcon
            className="size-6 text-foreground"
            icon={PipelineIcon}
          />
        </EmptyMedia>
        <EmptyTitle>No pipelines found</EmptyTitle>
        <EmptyDescription>
          No pipelines yet. Create a pipeline to orchestrate multiple jobs.
        </EmptyDescription>
      </EmptyHeader>
    </Empty>
  ) : (
    <NoProjectState user={session.user} />
  );

  return (
    <Shell>
      <h1 className="sr-only">Pipelines</h1>
      <div className="flex items-center gap-3 pb-2.5">
        <InputWithStartIcon
          aria-label="Search"
          containerClassName="w-full max-w-[500px]"
          icon={<HugeiconsIcon icon={SearchIcon} size={16} />}
          onChange={(e) =>
            navigate({
              search: (prev) => ({
                ...prev,
                query: e.target.value || undefined,
                cursor: undefined,
              }),
            })
          }
          placeholder="Search pipelines"
          value={search.query ?? ""}
        />

        <FacetedStatusFilter
          onChange={handleStatusFiltersChange}
          options={ENABLED_STATUS_OPTIONS.map((status) => ({
            label: status,
            value: status,
          }))}
          values={selectedStatuses}
        />

        {actionPermissions.canCreate && (
          <Button
            className="shrink-0"
            render={<Link search={{ create: "1" }} to="/app/pipelines" />}
          >
            <HugeiconsIcon className="size-4" icon={PlusIcon} />
            Create pipeline
          </Button>
        )}
      </div>

      <section aria-label="Pipelines">
        <DataGrid
          emptyMessage={emptyState}
          loading={tableData.isLoading}
          onRowClick={handleRowClick}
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
          <DataGridSelectionBar
            actions={[
              ...(selectedIds.length === 1
                ? [
                    {
                      label: "View",
                      icon: EyeIcon,
                      onClick: () => {
                        const pipeline = table
                          .getRowModel()
                          .rows.find((r) => r.id === selectedIds[0])?.original;
                        if (pipeline) {
                          handleRowClick(pipeline);
                        }
                      },
                    },
                  ]
                : []),
              ...(actionPermissions.canTrigger
                ? [
                    {
                      label: "Trigger",
                      icon: PlayActionIcon,
                      onClick: () => {
                        for (const id of selectedIds) {
                          triggerPipeline.mutate({ pipelineId: id });
                        }
                      },
                    },
                  ]
                : []),
              ...(actionPermissions.canPauseResume
                ? [
                    {
                      label: "Pause",
                      icon: PauseActionIcon,
                      onClick: () => {
                        for (const id of selectedIds) {
                          pausePipeline.mutate({ pipelineId: id });
                        }
                      },
                    },
                    {
                      label: "Resume",
                      icon: PlayActionIcon,
                      onClick: () => {
                        for (const id of selectedIds) {
                          resumePipeline.mutate({ pipelineId: id });
                        }
                      },
                    },
                  ]
                : []),
            ]}
          />
        </DataGrid>
      </section>

      <PipelineDetailSheet
        onOpenChange={setSheetOpen}
        open={sheetOpen}
        pipeline={selectedPipeline}
      />

      <PipelineFormDialog
        onCreated={setSelectedPipeline}
        onOpenChange={setFormOpen}
        open={formOpen}
      />

      <AlertDialog
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null);
          }
        }}
        open={!!deleteTarget}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete pipeline?</AlertDialogTitle>
            <AlertDialogDescription>
              This permanently deletes {deleteTarget?.name}. Existing pipeline
              run history remains available from the runs view.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction
              disabled={deletePipeline.isPending}
              onClick={() => {
                if (deleteTarget) {
                  deletePipeline.mutate(deleteTarget.id, {
                    onSuccess: () => setDeleteTarget(null),
                  });
                }
              }}
            >
              <HugeiconsIcon className="size-4" icon={TrashIcon} />
              Delete pipeline
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </Shell>
  );
}
