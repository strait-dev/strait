import { apiErrorStatus } from "@/lib/api-error-status";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";

/** Deletes the projects in the Go API. One that is already gone counts as deleted. */
export async function deleteBackendProjects(
  projectIds: string[]
): Promise<void> {
  for (const projectId of projectIds) {
    try {
      await runWithSentryReport(
        apiEffect("DELETE", "/v2/projects/{project_id}", {
          path: { project_id: projectId },
          projectId,
        })
      );
    } catch (error) {
      if (apiErrorStatus(error) === 404) {
        continue;
      }
      throw error;
    }
  }
}
