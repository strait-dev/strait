import type { Approval, ApprovalState } from "@/hooks/api/types";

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
): { state?: ApprovalState; waiting?: boolean } => {
  if (view === "waiting") {
    return { waiting: true };
  }
  return view === "all" ? {} : { state: view };
};

/** The keyword the shared status badge has a color for, and the words it shows. */
const STATE_BADGES: Record<ApprovalState, { status: string; label: string }> = {
  pending: { status: "pending", label: "Waiting" },
  approved: { status: "completed", label: "Approved" },
  rejected: { status: "failed", label: "Rejected" },
  expired: { status: "expired", label: "Expired" },
  canceled: { status: "canceled", label: "Canceled" },
};

/** An approval nobody answered in time reads as expired before its state says so. */
export const approvalBadge = (approval: Pick<Approval, "state" | "lapsed">) =>
  STATE_BADGES[
    approval.state === "pending" && approval.lapsed ? "expired" : approval.state
  ];

export const isWaiting = (approval: Pick<Approval, "state" | "lapsed">) =>
  approval.state === "pending" && !approval.lapsed;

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
    const role = approver.slice(ROLE_PREFIX.length);
    return `Everybody with the role ${names.roles.get(role) ?? role}`;
  }
  return names.people.get(approver) ?? approver;
};
