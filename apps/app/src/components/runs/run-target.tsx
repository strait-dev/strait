import { Badge } from "@setluca/ui/components/badge";
import { Link } from "@tanstack/react-router";
import type { RunKind, RunSummary } from "@/hooks/api/types";
import { shortRunId } from "@/lib/run-id";
import { RUN_KIND_LABELS } from "@/lib/status";

export function RunKindBadge({ kind }: { kind: RunKind }) {
  return <Badge variant="outline">{RUN_KIND_LABELS[kind]}</Badge>;
}

export const TARGET_PAGES = {
  job: "/app/jobs/$id",
  pipeline: "/app/pipelines/$id",
  workflow: "/app/workflows/$id",
} as const satisfies Record<RunKind, string>;

/** What ran, as a link to its page. */
export function RunTargetLink({
  run,
  full = false,
}: {
  run: Pick<RunSummary, "target">;
  full?: boolean;
}) {
  const { kind, id } = run.target;
  const label = full ? id : shortRunId(id);
  return (
    <Link
      className="font-mono text-xs hover:underline"
      params={{ id }}
      title={id}
      to={TARGET_PAGES[kind]}
    >
      {label}
    </Link>
  );
}

export function RunLink({ id }: { id: string }) {
  return (
    <Link
      className="font-mono text-xs hover:underline"
      params={{ id }}
      title={id}
      to="/app/runs/$id"
    >
      {shortRunId(id)}
    </Link>
  );
}
