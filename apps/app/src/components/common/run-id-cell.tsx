import { CopyButton } from "@setluca/ui/components/copy-button";
import { cn } from "@setluca/ui/utils";
import { shortRunId } from "@/lib/run-id";

/**
 * Table cell for a run id: shows the distinguishing end of the id, keeps the
 * full id in the title, and copies the full id. Job and other entity ids keep
 * using `IdCell`, which shows the start of the id.
 */
export function RunIdCell({
  id,
  className,
}: {
  id: string;
  className?: string;
}) {
  return (
    <div
      className={cn("flex items-center gap-1", className)}
      data-slot="run-id-cell"
    >
      <span className="type-id text-muted-foreground" title={id}>
        {shortRunId(id)}
      </span>
      <CopyButton aria-label="Copy ID" className="size-7" text={id} />
    </div>
  );
}
