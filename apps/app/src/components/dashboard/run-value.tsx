import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@strait/ui/components/button";
import { CodeBlock } from "@strait/ui/components/code-block";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from "@strait/ui/components/empty";
import type { JobRun } from "@/hooks/api/types";
import { type RunValueName, useDownloadRunValue } from "@/hooks/api/use-runs";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { formatBytes } from "@/lib/format";
import { DownloadIcon } from "@/lib/icons";

type RunValueProps = {
  run: JobRun;
  name: RunValueName;
  /** Shown for a run that has no such value. */
  empty: string;
  maxHeight: number;
};

/** The payload or the result of a run. A large one is not part of the run, so it is offered as a file. */
export function RunValue({ run, name, empty, maxHeight }: RunValueProps) {
  const download = useDownloadRunValue();
  const isHydrated = useIsHydrated();
  const stored = name === "payload" ? run.payload_ref : run.result_ref;

  if (stored) {
    return (
      <Empty>
        <EmptyHeader>
          <EmptyTitle>Large {name}</EmptyTitle>
          <EmptyDescription>
            This {name} is {formatBytes(stored.size)}, too large to show here.
          </EmptyDescription>
        </EmptyHeader>
        <Button
          disabled={!isHydrated || download.isPending}
          onClick={() => download.mutate({ runId: run.id, name })}
          variant="outline"
        >
          <HugeiconsIcon className="mr-1.5" icon={DownloadIcon} size={14} />
          {download.isPending ? "Downloading…" : `Download ${name}`}
        </Button>
      </Empty>
    );
  }

  const value = run[name];
  return (
    <CodeBlock
      code={value == null ? empty : JSON.stringify(value, null, 2)}
      language="json"
      maxHeight={maxHeight}
      wrap
    />
  );
}
