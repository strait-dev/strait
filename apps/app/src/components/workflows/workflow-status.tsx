import { StatusBadge } from "@setluca/ui/components/status-badge";
import type { Workflow } from "@/hooks/api/use-workflows";

/** Whether a workflow takes triggers. An archived one takes none, on or off. */
export function WorkflowStatus({
  workflow,
}: {
  workflow: Pick<Workflow, "archived_at" | "enabled">;
}) {
  if (workflow.archived_at) {
    return <StatusBadge label="Archived" status="disabled" />;
  }
  return <StatusBadge status={workflow.enabled ? "enabled" : "disabled"} />;
}
