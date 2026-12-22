import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { JsonViewer } from "@setluca/ui/components/json-viewer";
import {
  Sheet,
  SheetContent,
  SheetHeader,
  SheetTitle,
} from "@setluca/ui/components/sheet";
import { Fragment } from "react";
import type { AuditEvent } from "@/hooks/api/use-audit-log";
import { auditActor } from "@/lib/audit-log";

type AuditEventSheetProps = {
  event: AuditEvent | null;
  onClose: () => void;
  people: Map<string, string>;
};

/** One entry of the audit log, with all that it holds. */
export function AuditEventSheet({
  event,
  onClose,
  people,
}: AuditEventSheetProps) {
  const facts = event
    ? [
        ["When", new Date(event.created_at).toLocaleString()],
        ["Who", auditActor(event, people)],
        ["What", `${event.resource_type} ${event.resource_id}`],
        ["Address", event.remote_ip],
        ["Program", event.user_agent],
        ["Request", event.request_id],
        ["Position", event.seq],
        ["Hash", event.entry_hash],
      ].filter(([, value]) => value)
    : [];
  return (
    <Sheet
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open={!!event}
    >
      <SheetContent className="flex flex-col overflow-y-auto">
        <SheetHeader>
          <SheetTitle className="font-mono text-sm">{event?.action}</SheetTitle>
        </SheetHeader>
        <div className="space-y-6 px-6 pb-6">
          <DescriptionList orientation="horizontal" size="sm">
            {facts.map(([term, value]) => (
              <Fragment key={term}>
                <DescriptionTerm>{term}</DescriptionTerm>
                <DescriptionDetails className="break-all">
                  {value}
                </DescriptionDetails>
              </Fragment>
            ))}
          </DescriptionList>
          {event?.details ? (
            <div>
              <h3 className="mb-3 text-section-title">Details</h3>
              <JsonViewer
                copyable
                data={event.details}
                defaultExpanded={2}
                key={event.id}
              />
            </div>
          ) : null}
        </div>
      </SheetContent>
    </Sheet>
  );
}
