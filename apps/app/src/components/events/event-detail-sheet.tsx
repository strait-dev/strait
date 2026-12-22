import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import {
  Sheet,
  SheetContent,
  SheetHeader,
  SheetTitle,
} from "@setluca/ui/components/sheet";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import InlineError from "@/components/common/inline-error";
import { RunLink, RunTargetLink } from "@/components/runs/run-target";
import { type EventDetail, eventQueryOptions } from "@/hooks/api/use-events";

const OUTCOME_STATUS = {
  started: "completed",
  sent: "completed",
  rejected: "canceled",
  failed: "failed",
} as const satisfies Record<
  NonNullable<EventDetail["outcomes"]>[number]["result"],
  string
>;

type EventDetailSheetProps = { eventId: string | null; onClose: () => void };

/** What came in, and what it did. */
export function EventDetailSheet({ eventId, onClose }: EventDetailSheetProps) {
  const { data, isError, refetch } = useQuery({
    ...eventQueryOptions(eventId ?? ""),
    enabled: !!eventId,
    throwOnError: false,
  });
  return (
    <Sheet
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open={!!eventId}
    >
      <SheetContent className="flex flex-col overflow-y-auto">
        <SheetHeader>
          <SheetTitle className="font-mono text-sm">{eventId}</SheetTitle>
        </SheetHeader>
        <div className="mt-4 flex-1 space-y-6 overflow-y-auto px-6 pb-6">
          {isError ? (
            <InlineError
              message="The event could not be read"
              onRetry={() => refetch()}
            />
          ) : null}
          {data ? <EventFacts event={data as EventDetail} /> : null}
        </div>
      </SheetContent>
    </Sheet>
  );
}

function EventFacts({ event }: { event: EventDetail }) {
  const outcomes = event.outcomes ?? [];
  const endedWaits = event.ended_waits ?? [];
  return (
    <>
      <DescriptionList orientation="horizontal" size="sm">
        <DescriptionTerm>Source</DescriptionTerm>
        <DescriptionDetails>{event.event_source_id || "-"}</DescriptionDetails>
        <DescriptionTerm>Key</DescriptionTerm>
        <DescriptionDetails>{event.key || "-"}</DescriptionDetails>
        <DescriptionTerm>Dedupe key</DescriptionTerm>
        <DescriptionDetails>{event.dedupe_key || "-"}</DescriptionDetails>
        <DescriptionTerm>Sent by</DescriptionTerm>
        <DescriptionDetails>{event.sent_by || "-"}</DescriptionDetails>
        <DescriptionTerm>Received</DescriptionTerm>
        <DescriptionDetails>
          {new Date(event.received_at).toLocaleString()}
        </DescriptionDetails>
      </DescriptionList>

      <section aria-label="What it did" className="space-y-2">
        <h3 className="font-medium text-sm">What it did</h3>
        {outcomes.length === 0 && endedWaits.length === 0 ? (
          <p className="text-muted-foreground text-sm">
            {event.key && !event.delivered_at
              ? "The waits on its key are still being woken."
              : "It started no run and ended no wait."}
          </p>
        ) : null}
        <ul className="space-y-2 text-sm">
          {outcomes.map((outcome) => (
            <li
              className="flex items-center gap-2"
              key={`${outcome.event_trigger_id}-${outcome.run_id}`}
            >
              <StatusBadge
                label={outcome.result}
                status={OUTCOME_STATUS[outcome.result]}
              />
              {outcome.target ? (
                <RunTargetLink run={{ target: outcome.target }} />
              ) : null}
              {outcome.run_id ? <RunLink id={outcome.run_id} /> : null}
              <span className="text-muted-foreground">{outcome.reason}</span>
            </li>
          ))}
          {endedWaits.map((wait) => (
            <li className="flex items-center gap-2" key={wait.wait_id}>
              <StatusBadge label="Wait ended" status="completed" />
              <RunLink id={wait.run_id} />
            </li>
          ))}
        </ul>
        {event.more_ended_waits ? (
          <p className="text-muted-foreground text-sm">
            It ended more waits than are shown here.
          </p>
        ) : null}
      </section>

      <section aria-label="Payload" className="space-y-2">
        <h3 className="font-medium text-sm">Payload</h3>
        <CodeBlock
          code={
            event.payload == null
              ? "No payload"
              : JSON.stringify(event.payload, null, 2)
          }
          language="json"
          maxHeight={300}
          wrap
        />
      </section>
    </>
  );
}
