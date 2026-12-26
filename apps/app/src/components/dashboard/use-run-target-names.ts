import type { RunSummary } from "@/hooks/api/types";
import { useTargets } from "@/hooks/api/use-targets";
import { shortRunId } from "@/lib/run-id";

/** Names what a run ran. The API gives a run only the id of it, which stays for one the lists do not have. */
export function useRunTargetNames() {
  const targets = useTargets(["job", "pipeline", "workflow"]);
  return ({ id, kind }: RunSummary["target"]): string =>
    targets[kind].find((target) => target.id === id)?.name ?? shortRunId(id);
}
