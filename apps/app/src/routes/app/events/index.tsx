import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import { useState } from "react";
import { z } from "zod/v4";
import { CursorPagination } from "@/components/common/cursor-pagination";
import ErrorComponent from "@/components/common/error-component";
import NoProjectState from "@/components/common/no-project-state";
import { Nothing } from "@/components/common/nothing";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import { SearchField } from "@/components/common/search-field";
import TablePageSkeleton from "@/components/common/table-page-skeleton";
import { EventDetailSheet } from "@/components/events/event-detail-sheet";
import { EventStorage } from "@/components/events/event-storage";
import { SendEventDialog } from "@/components/events/send-event-dialog";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse, StoredEvent } from "@/hooks/api/types";
import {
  eventStorageQueryOptions,
  eventsQueryOptions,
} from "@/hooks/api/use-events";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useCursorPagination } from "@/hooks/use-cursor-pagination";
import { LayersIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const searchSchema = z.object({
  query: z.string().optional(),
  cursor: z.string().optional(),
  perPage: z.coerce.number().optional(),
});

export const Route = createFileRoute("/app/events/")({
  validateSearch: zodValidator(searchSchema),
  loaderDeps: ({ search }) => ({
    limit: search.perPage ?? 20,
    cursor: search.cursor,
  }),
  loader: async ({ context, deps }) => {
    const { session } = context as AppRouteContext;
    const hasProject = !!session.user.activeProjectId;
    if (hasProject) {
      // The storage line is optional: prefetchQuery never throws, so a failed
      // read of it does not fail the page.
      await Promise.all([
        context.queryClient.ensureQueryData(eventsQueryOptions(deps)),
        context.queryClient.prefetchQuery(eventStorageQueryOptions()),
      ]);
    }
    return { hasProject, session };
  },
  head: () => ({ meta: seo({ title: "Events" }) }),
  pendingComponent: TablePageSkeleton,
  errorComponent: ErrorComponent,
  component: EventsPage,
});

const columns: AppColumnDef<StoredEvent>[] = [
  {
    accessorKey: "id",
    header: "Event ID",
    cell: ({ row }) => <span className="type-id">{row.original.id}</span>,
  },
  {
    accessorKey: "event_source_id",
    header: "Source",
    cell: ({ row }) => (
      <span className="type-id">
        {row.original.event_source_id || <Nothing />}
      </span>
    ),
  },
  {
    accessorKey: "key",
    header: "Key",
    cell: ({ row }) => (
      <span className="type-id line-clamp-1 max-w-[400px]">
        {row.original.key || <Nothing />}
      </span>
    ),
  },
  {
    accessorKey: "sent_by",
    header: "Sent by",
    cell: ({ row }) => (
      <span className="text-muted-foreground text-xs">
        {row.original.sent_by || <Nothing />}
      </span>
    ),
  },
  {
    accessorKey: "received_at",
    header: "Received",
    cell: ({ row }) => <RelativeTime value={row.original.received_at} />,
  },
];

function EventsPage() {
  usePageEvent("events_viewed");
  const { hasProject, session } = Route.useLoaderData();
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const pagination = useCursorPagination(
    { cursor: search.cursor, perPage: search.perPage },
    navigate
  );
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const [openEventId, setOpenEventId] = useState<string | null>(null);
  const { data } = useQuery({
    ...eventsQueryOptions({
      limit: pagination.perPage,
      cursor: pagination.cursor,
    }),
    enabled: hasProject,
  });

  if (!hasProject) {
    return (
      <Shell>
        <PageHeading
          description="What your systems sent to Strait, and the runs that each event started."
          title="Events"
        />
        <NoProjectState user={session.user} />
      </Shell>
    );
  }

  const page = data as PaginatedResponse<StoredEvent> | undefined;
  const query = search.query?.trim().toLowerCase();
  const events = (page?.data ?? []).filter(
    (event) =>
      !query ||
      [event.id, event.key, event.event_source_id, event.dedupe_key].some(
        (value) => value?.toLowerCase().includes(query)
      )
  );

  return (
    <Shell>
      <PageHeading
        actions={permissions.canSendEvents ? <SendEventDialog /> : null}
        description="What your systems sent to Strait, and the runs that each event started."
        title="Events"
      />
      <div className="flex items-center gap-3">
        <SearchField
          onQueryChange={(query) =>
            navigate({ search: (prev) => ({ ...prev, query }) })
          }
          placeholder="Search events"
          query={search.query}
        />
      </div>

      <EventStorage />

      <ResourceGrid
        columns={columns}
        empty={{
          icon: LayersIcon,
          onClearFilters: query
            ? () =>
                navigate({ search: (prev) => ({ ...prev, query: undefined }) })
            : undefined,
          title: "No events yet",
          docs: { label: "Send an event", path: "/guides/webhooks-and-events" },
          description:
            "An event that you send shows up here, with the runs it started and the waits it ended.",
        }}
        footer={
          <CursorPagination
            cursor={{
              pageSize: pagination.perPage,
              hasMore: page?.has_more ?? false,
              canGoBack: pagination.canGoBack,
              onNext: () => {
                if (page?.next_cursor) {
                  pagination.goNext(page.next_cursor);
                }
              },
              onPrev: pagination.goPrev,
              onPageSizeChange: pagination.setPerPage,
            }}
            rowCount={events.length}
          />
        }
        label="Events"
        onRowClick={(event) => setOpenEventId(event.id)}
        rows={events}
      />
      <EventDetailSheet
        eventId={openEventId}
        onClose={() => setOpenEventId(null)}
      />
    </Shell>
  );
}
