import { useQuery } from "@tanstack/react-query";
import type { MemberData } from "@/hooks/auth/use-member";
import { membersQueryOptions } from "@/hooks/auth/use-member";

/**
 * Whether the person is an owner or admin of the organization. The API lets
 * them create projects and read the usage of the organization, with or without
 * a role in a project. It checks each call again.
 */
export const isOrganizationAdmin = (
  members: Pick<MemberData, "userId" | "role">[] | undefined,
  userId: string
): boolean => {
  const role = members?.find((member) => member.userId === userId)?.role;
  return role === "owner" || role === "admin";
};

/** Returns the current user's role and permission flags within an organization. */
export const useOrganizationRole = (
  organizationId: string | null | undefined,
  userId: string
) => {
  const { data, isPlaceholderData } = useQuery({
    ...membersQueryOptions({ organizationId: organizationId ?? "" }),
    enabled: !!organizationId,
  });
  // While another organization loads, the list is the one of the last one.
  const members = isPlaceholderData ? undefined : data;
  const currentMember = members?.find((m: MemberData) => m.userId === userId);
  return {
    role: currentMember?.role ?? null,
    isOwner: currentMember?.role === "owner",
    isAdmin: isOrganizationAdmin(members, userId),
    isMember: !!currentMember,
  };
};
