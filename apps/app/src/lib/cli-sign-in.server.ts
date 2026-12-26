import { getAuthPool } from "@/lib/auth.server";
import { publicId, storedProjectIds } from "@/lib/public-id";
import {
  type AuthzContext,
  requireActiveProjectAccess,
} from "@/middlewares/require-access";

export type CliSignInTarget = {
  projectId: string;
  projectName: string;
  organizationName: string;
};

/** The project that the key of a CLI sign-in is for. Null when the person has none open. */
export async function readCliSignInTarget(
  context: AuthzContext
): Promise<CliSignInTarget | null> {
  if (!context.activeProjectId) {
    return null;
  }
  const projectId = await requireActiveProjectAccess(context);
  const result = await getAuthPool().query<{
    project_name: string;
    organization_name: string;
  }>(
    `SELECT p.name AS project_name, o.name AS organization_name
     FROM project p
     JOIN organization o ON o.id = p.organization_id
     WHERE p.id = ANY($1::text[]) AND p.organization_id = $2`,
    [storedProjectIds(projectId), context.activeOrganizationId]
  );
  const row = result.rows[0];
  if (!row) {
    throw new Error("Forbidden");
  }
  return {
    projectId,
    projectName: row.project_name,
    organizationName: row.organization_name,
  };
}

/**
 * The project that the person saw, when it is still the one they have open. The
 * key is never for another project than the page named.
 */
export async function requireShownProject(
  context: AuthzContext,
  shownProjectId: string
): Promise<string> {
  const projectId = await requireActiveProjectAccess(context);
  if (projectId !== publicId("prj", shownProjectId)) {
    throw new Error(
      "You opened another project after this page. Reload the page and check the project."
    );
  }
  return projectId;
}
