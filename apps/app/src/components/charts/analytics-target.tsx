import { Link } from "@tanstack/react-router";
import type { RunKind, RunStatus } from "@/hooks/api/types";
import { type Target, useTargets } from "@/hooks/api/use-targets";
import { publicId, uuidOf } from "@/lib/public-id";
import { shortRunId } from "@/lib/run-id";

export type AnalyticsTarget = {
  id: string;
  /** Undefined when the lists of the project do not have it, as after it was deleted. */
  kind?: "job" | "workflow";
  name: string;
};

/**
 * What a row of analytics is about. The API calls every id there a job id, also that of a workflow, and knows the slug
 * of a job only.
 */
export function analyticsTarget(
  row: { job_id: string; slug: string },
  targets: Pick<Record<RunKind, Target[]>, "job" | "workflow">
): AnalyticsTarget {
  const job = targets.job.find(({ id }) => id === row.job_id);
  if (job) {
    return { id: job.id, kind: "job", name: job.name };
  }
  const uuid = uuidOf("job", row.job_id);
  const workflowId = uuid && publicId("wf", uuid);
  const workflow = targets.workflow.find(({ id }) => id === workflowId);
  if (workflow) {
    return { id: workflow.id, kind: "workflow", name: workflow.name };
  }
  return row.slug && row.slug !== row.job_id
    ? // Only a job has a slug here, so this is one past the first page of jobs, or one that is gone.
      { id: row.job_id, kind: "job", name: row.slug }
    : { id: row.job_id, name: shortRunId(row.job_id) };
}

/** Names the rows of analytics. */
export function useAnalyticsTargets() {
  const targets = useTargets(["job", "workflow"]);
  return (row: { job_id: string; slug: string }) =>
    analyticsTarget(row, targets);
}

const LINK = "rounded-sm hover:underline";

/** Opens the runs of the job or the workflow, limited to some statuses. */
export function TargetRunsLink({
  statuses,
  target: { id, kind, name },
}: {
  statuses?: RunStatus[];
  target: AnalyticsTarget;
}) {
  return kind ? (
    <Link
      className={LINK}
      search={{ kind, target: id, status: statuses, nested: true }}
      title={name}
      to="/app/runs"
    >
      {name}
    </Link>
  ) : (
    <span title={id}>{name}</span>
  );
}

/** Opens the page of the job or the workflow. */
export function TargetPageLink({
  target: { id, kind, name },
}: {
  target: AnalyticsTarget;
}) {
  return kind ? (
    <Link
      className={LINK}
      params={{ id }}
      title={name}
      to={kind === "job" ? "/app/jobs/$id" : "/app/workflows/$id"}
    >
      {name}
    </Link>
  ) : (
    <span title={id}>{name}</span>
  );
}
