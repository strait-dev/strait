import {
  findProjectMembership,
  projectRoleHasScope,
} from "@/middlewares/project-role";
import type { AuthzContext } from "@/middlewares/require-access";
import {
  requireActiveProjectAccess,
  requireProjectAccess,
} from "@/middlewares/require-access";

export async function requireProjectMembership(
  userId: string,
  projectId: string,
  activeOrganizationId: string | undefined
) {
  await requireProjectAccess(userId, projectId, activeOrganizationId);
  const membership = await findProjectMembership(projectId, userId);

  if (!membership?.role_id) {
    throw new Error("Forbidden");
  }

  return membership;
}

export async function requireProjectScope(
  userId: string,
  projectId: string,
  activeOrganizationId: string | undefined,
  scope: string
): Promise<string> {
  await requireProjectAccess(userId, projectId, activeOrganizationId);
  const allowed = await projectRoleHasScope(projectId, userId, scope);
  if (!allowed) {
    throw new Error("Forbidden");
  }

  return projectId;
}

export async function requireActiveProjectScope(
  context: AuthzContext,
  scope: string
): Promise<string> {
  const projectId = await requireActiveProjectAccess(context);
  const allowed = await projectRoleHasScope(projectId, context.user.id, scope);
  if (!allowed) {
    throw new Error("Forbidden");
  }

  return projectId;
}
