import { HugeiconsIcon } from "@hugeicons/react";
import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@setluca/ui/components/alert";
import { RelativeTime } from "@/components/common/relative-time";
import type { Approval } from "@/hooks/api/types";
import { type ApprovalNames, reasonLabel } from "@/lib/approvals";
import { CheckCircleIcon, ClockIcon, XCircleIcon } from "@/lib/icons";

type ApprovalOutcomeProps = {
  approval: Approval;
  names: ApprovalNames;
  /** The signed-in person, who reads as "you". */
  userId: string;
};

/** How an approval ended: who answered, why, or that nobody did. */
const ApprovalOutcome = ({ approval, names, userId }: ApprovalOutcomeProps) => {
  const { decision } = approval;
  if (decision) {
    const verb = decision.verdict === "approve" ? "Approved" : "Rejected";
    const person = names.people.get(decision.actor_id) ?? decision.actor_id;
    return (
      <Alert>
        <HugeiconsIcon
          aria-hidden="true"
          className={
            decision.verdict === "approve" ? "text-success" : "text-destructive"
          }
          icon={decision.verdict === "approve" ? CheckCircleIcon : XCircleIcon}
        />
        <AlertTitle className="break-words">
          {verb} by {decision.actor_id === userId ? "you" : person}
        </AlertTitle>
        <AlertDescription>
          <p>
            {reasonLabel(decision.reason_code)},{" "}
            <RelativeTime value={decision.decided_at} />
          </p>
          {decision.note ? (
            <p className="whitespace-pre-wrap break-words">{decision.note}</p>
          ) : null}
        </AlertDescription>
      </Alert>
    );
  }
  if (approval.status === "canceled") {
    return (
      <Alert>
        <AlertTitle>No answer is needed any more</AlertTitle>
        <AlertDescription>
          The run ended before anybody answered.
        </AlertDescription>
      </Alert>
    );
  }
  return (
    <Alert variant="warning">
      <HugeiconsIcon aria-hidden="true" icon={ClockIcon} />
      <AlertTitle>The time to answer has passed</AlertTitle>
      <AlertDescription>
        {approval.status === "approved"
          ? "Nobody answered in time, and the run went on."
          : "Nobody answered in time, so it was not approved."}
      </AlertDescription>
    </Alert>
  );
};

export default ApprovalOutcome;
