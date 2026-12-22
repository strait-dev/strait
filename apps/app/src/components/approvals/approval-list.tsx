import {
  Item,
  ItemActions,
  ItemContent,
  ItemDescription,
  ItemTitle,
} from "@setluca/ui/components/item";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { Link } from "@tanstack/react-router";
import { RelativeTime } from "@/components/common/relative-time";
import type { Approval } from "@/hooks/api/types";
import { approvalBadge, isWaiting } from "@/lib/approvals";

/** The approvals as a list of links, so a row opens with a tap or with Enter. */
const ApprovalList = ({ approvals }: { approvals: Approval[] }) => (
  <ul aria-label="Approvals" className="flex flex-col gap-2">
    {approvals.map((approval) => (
      <li key={approval.id}>
        <Item
          className="flex-nowrap items-start"
          render={<Link params={{ id: approval.id }} to="/app/approvals/$id" />}
          variant="outline"
        >
          <ItemContent className="min-w-0">
            <ItemTitle className="line-clamp-2 w-full break-words">
              {approval.summary || "No summary"}
            </ItemTitle>
            <ItemDescription>
              Asked{" "}
              <RelativeTime focusable={false} value={approval.requested_at} />
              {isWaiting(approval) && approval.expires_at ? (
                <>
                  {" · expires "}
                  <RelativeTime focusable={false} value={approval.expires_at} />
                </>
              ) : null}
              {approval.decided_at ? (
                <>
                  {" · ended "}
                  <RelativeTime focusable={false} value={approval.decided_at} />
                </>
              ) : null}
            </ItemDescription>
          </ItemContent>
          <ItemActions className="shrink-0">
            <StatusBadge showDot {...approvalBadge(approval)} />
          </ItemActions>
        </Item>
      </li>
    ))}
  </ul>
);

export default ApprovalList;
