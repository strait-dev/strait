import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { CodeBlock } from "@setluca/ui/components/code-block";
import { CopyButton } from "@setluca/ui/components/copy-button";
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
import { RunLink } from "@/components/runs/run-target";
import type { Wait } from "@/hooks/api/types";
import { capitalize } from "@/lib/format";

type WaitDetailSheetProps = { onClose: () => void; wait: Wait | null };

const words = (value: string) => capitalize(value.replaceAll("_", " "));

/** What a run waits for, and what it asked with. */
export function WaitDetailSheet({ onClose, wait }: WaitDetailSheetProps) {
  return (
    <Sheet
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open={!!wait}
    >
      <SheetContent className="flex flex-col overflow-y-auto overscroll-contain">
        <SheetHeader>
          <SheetTitle className="type-id break-all pe-8">
            {wait?.event_key}
          </SheetTitle>
        </SheetHeader>
        {wait ? <WaitFacts wait={wait} /> : null}
      </SheetContent>
    </Sheet>
  );
}

function WaitFacts({ wait }: { wait: Wait }) {
  const runId = wait.job_run_id ?? wait.pipeline_run_id;
  return (
    <div className="space-y-6 px-6 pb-6">
      {wait.error ? (
        <Alert variant="destructive">
          <AlertDescription>{wait.error}</AlertDescription>
        </Alert>
      ) : null}
      <DescriptionList orientation="horizontal" size="sm">
        <DescriptionTerm>Status</DescriptionTerm>
        <DescriptionDetails>
          <StatusBadge status={wait.status} />
        </DescriptionDetails>
        <DescriptionTerm>Event key</DescriptionTerm>
        <DescriptionDetails className="flex items-center gap-1">
          <span className="type-id min-w-0 break-all">{wait.event_key}</span>
          <CopyButton aria-label="Copy event key" text={wait.event_key} />
        </DescriptionDetails>
        {runId ? (
          <>
            <DescriptionTerm>Run</DescriptionTerm>
            <DescriptionDetails>
              <RunLink id={runId} />
            </DescriptionDetails>
          </>
        ) : null}
        <DescriptionTerm>Source</DescriptionTerm>
        <DescriptionDetails>{words(wait.source_type)}</DescriptionDetails>
        {wait.trigger_type ? (
          <>
            <DescriptionTerm>Type</DescriptionTerm>
            <DescriptionDetails>{words(wait.trigger_type)}</DescriptionDetails>
          </>
        ) : null}
        <DescriptionTerm>Waiting since</DescriptionTerm>
        <DescriptionDetails>
          {new Date(wait.requested_at).toLocaleString()}
        </DescriptionDetails>
      </DescriptionList>
      {wait.request_payload == null ? null : (
        <section aria-label="Payload" className="space-y-2">
          <h3 className="type-section">Payload</h3>
          <CodeBlock
            code={JSON.stringify(wait.request_payload, null, 2)}
            language="json"
            maxHeight={300}
            wrap
          />
        </section>
      )}
    </div>
  );
}
