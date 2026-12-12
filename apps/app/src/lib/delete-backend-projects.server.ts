import { apiPath } from "@/lib/api-client.server";
import { apiErrorStatus } from "@/lib/api-error-status";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";

/** Deletes the projects in the Go API. One that is already gone counts as deleted. */
export async function deleteBackendProjects(
  projectIds: string[]
): Promise<void> {
  for (const projectId of projectIds) {
    try {
      await runWithSentryReport(
        apiEffect(apiPath`/v1/projects/${projectId}`, {
          method: "DELETE",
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
