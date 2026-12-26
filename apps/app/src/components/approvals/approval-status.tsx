import { StatusBadge } from "@setluca/ui/components/status-badge";
import type { Approval } from "@/hooks/api/types";
import { approvalBadge, isWaiting } from "@/lib/approvals";

/** Where an approval is. One that waits for a person has the color of a run that waits. */
export function ApprovalStatusBadge({ approval }: { approval: Approval }) {
  const { label, status } = approvalBadge(approval);
  return (
    <StatusBadge
      label={label}
      showDot
      status={isWaiting(approval) ? "waiting" : status}
    />
  );
}
