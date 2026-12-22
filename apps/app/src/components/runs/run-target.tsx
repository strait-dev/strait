import { Badge } from "@setluca/ui/components/badge";
import { Link } from "@tanstack/react-router";
import type { RunKind, RunSummary } from "@/hooks/api/types";
import { shortRunId } from "@/lib/run-id";
import { RUN_KIND_LABELS } from "@/lib/status";

export function RunKindBadge({ kind }: { kind: RunKind }) {
  return <Badge variant="outline">{RUN_KIND_LABELS[kind]}</Badge>;
}

/** The job or the pipeline that ran, as a link. A workflow has no page. */
export function RunTargetLink({
  run,
  full = false,
}: {
  run: Pick<RunSummary, "target">;
  full?: boolean;
}) {
  const { kind, id } = run.target;
  const label = full ? id : shortRunId(id);
  if (kind === "workflow") {
    return (
      <span className="font-mono text-xs" title={id}>
        {label}
      </span>
    );
  }
  return (
    <Link
      className="font-mono text-xs hover:underline"
      params={{ id }}
      title={id}
      to={kind === "job" ? "/app/jobs/$id" : "/app/pipelines/$id"}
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
