import { useQuery } from "@tanstack/react-query";
import type {
  Job,
  PaginatedResponse,
  Pipeline,
  RunKind,
} from "@/hooks/api/types";
import { jobsQueryOptions } from "@/hooks/api/use-jobs";
import { pipelinesQueryOptions } from "@/hooks/api/use-pipelines";
import { workflowsQueryOptions } from "@/hooks/api/use-workflows";

export type Target = { id: string; name: string };

const TARGETS_LIMIT = 100;

/**
 * What a schedule or an event trigger can start, by kind. A kind that cannot
 * be read is empty: the person may be allowed one kind and not another.
 */
export function useTargets(kinds: RunKind[]): Record<RunKind, Target[]> {
  const jobs = useQuery({
    ...jobsQueryOptions({ limit: TARGETS_LIMIT }),
    enabled: kinds.includes("job"),
    throwOnError: false,
  }) as { data: PaginatedResponse<Job> | undefined };
  const pipelines = useQuery({
    ...pipelinesQueryOptions({ limit: TARGETS_LIMIT }),
    enabled: kinds.includes("pipeline"),
    throwOnError: false,
  }) as { data: PaginatedResponse<Pipeline> | undefined };
  const workflows = useQuery({
    ...workflowsQueryOptions(),
    enabled: kinds.includes("workflow"),
    throwOnError: false,
  });
  return {
    job: jobs.data?.data ?? [],
    pipeline: pipelines.data?.data ?? [],
    workflow: (workflows.data?.data ?? []).map(({ id, slug }) => ({
      id,
      name: slug,
    })),
  };
}
