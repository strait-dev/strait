import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { toast } from "@setluca/ui/components/toast";
import { CopyIcon } from "@/lib/icons";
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
  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(id);
      toast.success("ID copied to clipboard");
    } catch {
      toast.error("Could not copy ID");
    }
  };

  return (
    <div
      className={`flex items-center gap-2 ${className ?? ""}`.trim()}
      data-slot="run-id-cell"
    >
      <span className="font-mono text-muted-foreground text-sm" title={id}>
        {shortRunId(id)}
      </span>
      <Button
        aria-label="Copy ID"
        className="size-7"
        onClick={handleCopy}
        size="icon"
        variant="ghost"
      >
        <HugeiconsIcon icon={CopyIcon} size={12} />
      </Button>
    </div>
  );
}
