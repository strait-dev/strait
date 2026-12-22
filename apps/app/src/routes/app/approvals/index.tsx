import { HugeiconsIcon } from "@hugeicons/react";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import { Label } from "@setluca/ui/components/label";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { z } from "zod/v4";
import ApprovalList from "@/components/approvals/approval-list";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import InlineError from "@/components/common/inline-error";
import NoProjectState from "@/components/common/no-project-state";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { RESOURCE_TABLE_EMPTY_CLASS_NAME } from "@/components/tables/resource-table";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import { approvalsQueryOptions } from "@/hooks/api/use-approvals";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import {
  APPROVAL_VIEW_LABELS,
  APPROVAL_VIEWS,
  type ApprovalView,
  approvalViewFilter,
} from "@/lib/approvals";
import { CheckCircleIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const DEFAULT_VIEW: ApprovalView = "waiting";

const searchSchema = z.object({
  view: z.enum(APPROVAL_VIEWS).optional().catch(undefined),
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/approvals/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    ...approvalViewFilter(search.view ?? DEFAULT_VIEW),
    limit: search.perPage ?? 20,
    cursor: search.cursor,
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      await context.queryClient.ensureQueryData(approvalsQueryOptions(deps));
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Approvals" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: ApprovalsPage,
});

function ApprovalsPage() {
  usePageEvent("approvals_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const isHydrated = useIsHydrated();
  const view = search.view ?? DEFAULT_VIEW;

  return (
    <Shell>
      <h1 className="sr-only">Approvals</h1>
      {hasProject ? (
        <>
          <div className="flex items-center gap-2 pb-2.5">
            <Label htmlFor="approvals-view">Show</Label>
            <NativeSelect
              disabled={!isHydrated}
              id="approvals-view"
              onChange={(event) => {
                const next = event.target.value as ApprovalView;
                navigate({
                  search: (prev) => ({
                    ...prev,
                    view: next === DEFAULT_VIEW ? undefined : next,
                    cursor: undefined,
                  }),
                });
              }}
              value={view}
            >
              {APPROVAL_VIEWS.map((option) => (
                <NativeSelectOption key={option} value={option}>
                  {APPROVAL_VIEW_LABELS[option]}
                </NativeSelectOption>
              ))}
            </NativeSelect>
          </div>
          {/* Keyed, so the pages behind the current one belong to its view. */}
          <ApprovalResults key={view} view={view} />
        </>
      ) : (
        <NoProjectState user={session.user} />
      )}
    </Shell>
  );
}

function ApprovalResults({ view }: { view: ApprovalView }) {
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate
  );
  const { data, isError, refetch } = useQuery({
    ...approvalsQueryOptions({
      ...approvalViewFilter(view),
      limit: pagination.perPage,
      cursor: pagination.cursor,
    }),
    throwOnError: false,
  });
  const approvals = data?.data ?? [];

  return (
    <section aria-label="Approvals" className="flex flex-col gap-4">
      {isError ? (
        <InlineError
          message="The list could not be refreshed"
          onRetry={() => refetch()}
        />
      ) : null}
      {approvals.length > 0 ? <ApprovalList approvals={approvals} /> : null}
      {data && approvals.length === 0 ? <NoApprovals view={view} /> : null}
      {approvals.length > 0 || pagination.canGoBack ? (
        <CursorPagination
          cursor={{
            pageSize: pagination.perPage,
            hasMore: data?.has_more ?? false,
            canGoBack: pagination.canGoBack,
            onNext: () => {
              if (data?.next_cursor) {
                pagination.goNext(data.next_cursor);
              }
            },
            onPrev: pagination.goPrev,
            onPageSizeChange: pagination.setPerPage,
          }}
          rowCount={approvals.length}
        />
      ) : null}
    </section>
  );
}

function NoApprovals({ view }: { view: ApprovalView }) {
  return (
    <Empty className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg">
          <HugeiconsIcon
            className="size-6 text-foreground"
            icon={CheckCircleIcon}
          />
        </EmptyMedia>
        <EmptyTitle>
          {view === "waiting" ? "Nothing waits for you" : "No approvals here"}
        </EmptyTitle>
        <EmptyDescription>
          {view === "waiting"
            ? "When a run needs your answer before it goes on, it shows up here."
            : "You see the approvals you can answer, asked for or answered. Admins of the project see all of them."}
        </EmptyDescription>
      </EmptyHeader>
    </Empty>
  );
}
