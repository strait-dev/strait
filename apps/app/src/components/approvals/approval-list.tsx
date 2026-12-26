import { HugeiconsIcon } from "@hugeicons/react";
import { Link } from "@tanstack/react-router";
import { RelativeTime } from "@/components/common/relative-time";
import type { Approval } from "@/hooks/api/types";
import { isWaiting } from "@/lib/approvals";
import { ChevronRightIcon } from "@/lib/icons";
import { ApprovalStatusBadge } from "./approval-status";

/** The approvals as a list of links, so a row opens with a tap or with Enter. */
const ApprovalList = ({ approvals }: { approvals: Approval[] }) => (
  <ul
    aria-label="Approvals"
    className="divide-y overflow-hidden rounded-lg border"
  >
    {approvals.map((approval) => (
      <li key={approval.id}>
        <Link
          className="group flex min-w-0 items-center gap-4 px-4 py-3.5 transition-colors duration-(--duration-instant) hover:bg-muted/50 focus-visible:outline-focus focus-visible:-outline-offset-2"
          params={{ id: approval.id }}
          to="/app/approvals/$id"
        >
          <span className="flex min-w-0 flex-1 flex-col gap-1">
            <span className="line-clamp-2 break-words font-medium text-sm leading-snug">
              {approval.summary || "No summary"}
            </span>
            <span className="text-label text-muted-foreground">
              Asked{" "}
              <RelativeTime focusable={false} value={approval.requested_at} />
              <Ending approval={approval} />
            </span>
          </span>
          <ApprovalStatusBadge approval={approval} />
          <HugeiconsIcon
            aria-hidden="true"
            className="size-4 shrink-0 text-muted-foreground transition-transform duration-(--duration-fast) ease-out group-hover:translate-x-0.5"
            icon={ChevronRightIcon}
          />
        </Link>
      </li>
    ))}
  </ul>
);

/** When the time to answer runs out, or when the approval ended. */
function Ending({ approval }: { approval: Approval }) {
  if (approval.decided_at) {
    return (
      <>
        {" · ended "}
        <RelativeTime focusable={false} value={approval.decided_at} />
      </>
    );
  }
  if (isWaiting(approval) && approval.expires_at) {
    return (
      <>
        {" · expires "}
        <RelativeTime focusable={false} value={approval.expires_at} />
      </>
    );
  }
  return null;
}

export default ApprovalList;
