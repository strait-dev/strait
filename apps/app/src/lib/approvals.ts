import type { Approval, ApprovalStatus } from "@/hooks/api/types";
import { publicId } from "@/lib/public-id";

/** What the inbox can show. `waiting` is what waits for the signed-in person. */
export const APPROVAL_VIEWS = [
  "waiting",
  "pending",
  "approved",
  "rejected",
  "expired",
  "canceled",
  "all",
] as const;
export type ApprovalView = (typeof APPROVAL_VIEWS)[number];

export const APPROVAL_VIEW_LABELS: Record<ApprovalView, string> = {
  waiting: "Waiting for me",
  pending: "All waiting",
  approved: "Approved",
  rejected: "Rejected",
  expired: "Expired",
  canceled: "Canceled",
  all: "All approvals",
};

/** The query of the API that answers a view. */
export const approvalViewFilter = (
  view: ApprovalView
): { status?: ApprovalStatus; waiting?: boolean } => {
  if (view === "waiting") {
    return { waiting: true };
  }
  return view === "all" ? {} : { status: view };
};

/** The keyword the shared status badge has a color for, and the words it shows. */
const STATUS_BADGES: Record<ApprovalStatus, { status: string; label: string }> =
  {
    pending: { status: "pending", label: "Waiting" },
    approved: { status: "completed", label: "Approved" },
    rejected: { status: "failed", label: "Rejected" },
    expired: { status: "expired", label: "Expired" },
    canceled: { status: "canceled", label: "Canceled" },
  };

/** An approval nobody answered in time reads as expired before its status says so. */
export const approvalBadge = (approval: Pick<Approval, "status" | "lapsed">) =>
  STATUS_BADGES[
    approval.status === "pending" && approval.lapsed
      ? "expired"
      : approval.status
  ];

export const isWaiting = (approval: Pick<Approval, "status" | "lapsed">) =>
  approval.status === "pending" && !approval.lapsed;

/** `too_risky` as "Too risky". Projects add codes, so there is no list of words. */
export const reasonLabel = (code: string) => {
  const words = code.replaceAll("_", " ");
  return words.charAt(0).toUpperCase() + words.slice(1);
};

/** Names by user id and by role id, for the ids an approval carries. */
export type ApprovalNames = {
  people: ReadonlyMap<string, string>;
  roles: ReadonlyMap<string, string>;
};

const ROLE_PREFIX = "role:";
/** The entries the API writes when an approval names no person and no role. */
const GROUPS = new Map([
  ["any:member", "Anybody who may approve"],
  ["any:admin", "Every admin of the project"],
]);

/** Who an approver entry is: one person, or everybody with a role. */
export const approverLabel = (approver: string, names: ApprovalNames) => {
  const group = GROUPS.get(approver);
  if (group) {
    return group;
  }
  if (approver.startsWith(ROLE_PREFIX)) {
    const role = publicId("role", approver.slice(ROLE_PREFIX.length));
    return `Everybody with the role ${names.roles.get(role) ?? role}`;
  }
  return names.people.get(approver) ?? approver;
};
