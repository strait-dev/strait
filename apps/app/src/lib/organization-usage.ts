import { membersQueryOptions } from "@/hooks/auth/use-member";
import { isOrganizationAdmin } from "@/hooks/auth/use-permissions";
import type { AppRouteContext } from "@/routes/app/layout";

/**
 * Whether the person sees the usage of their organization, which the API shows
 * only to its owners and admins. A page asks before it loads, so that a member
 * gets an answer in words and not an empty page. It throws when the members
 * cannot be read, which is not the same as a person without the role.
 */
export async function readsOrganizationUsage({
  queryClient,
  session,
}: Pick<AppRouteContext, "queryClient" | "session">): Promise<boolean> {
  const organizationId = session.user.defaultOrganizationId;
  if (!organizationId) {
    return false;
  }
  const members = await queryClient.ensureQueryData(
    membersQueryOptions({ organizationId })
  );
  return isOrganizationAdmin(members, session.user.id);
}
