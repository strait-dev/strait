import { apiRequest } from "@/lib/api-client.server";
import { apiErrorStatus } from "@/lib/api-error-status";
import { requireProjectAccess } from "@/middlewares/require-access";

/**
 * Whether the signed-in person may open the project. The API answers it from
 * their own token; any failure but a refusal is thrown.
 */
export async function canOpenProject(projectId: string): Promise<boolean> {
  try {
    await apiRequest("GET", "/v2/projects/{project_id}", {
      path: { project_id: projectId },
      projectId,
    });
    return true;
  } catch (error) {
    const status = apiErrorStatus(error);
    if (status === 403 || status === 404) {
      return false;
    }
    throw error;
  }
}

/** Throws "Forbidden" unless the signed-in person may open the project. */
export async function requireProjectMembership(
  userId: string,
  projectId: string,
  activeOrganizationId: string | undefined
): Promise<void> {
  await requireProjectAccess(userId, projectId, activeOrganizationId);
  if (!(await canOpenProject(projectId))) {
    throw new Error("Forbidden");
  }
}

/**
 * The permissions of the signed-in person in the project, as the API tells them.
 * Empty for a person without a role in it. They only decide what the page
 * offers: the API checks each call again.
 */
export async function projectPermissions(projectId: string): Promise<string[]> {
  try {
    const me = await apiRequest("GET", "/v2/me", { projectId });
    return me.permissions ?? [];
  } catch (error) {
    if (apiErrorStatus(error) === 403) {
      return [];
    }
    throw error;
  }
}
