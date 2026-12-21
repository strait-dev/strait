import { ApiHelper, expect, test } from "../../fixtures";

test.describe("Usage limits", () => {
  // E2E-018: the server refuses the trigger past a project's runs_per_day
  // limit and GET /v2/usage/meters reports the limit, used and remaining
  // (internal/e2e/journey TestE2E018_ProjectLimitRefusesTrigger). The usage
  // page reads project costs and anomaly alerts only and never calls
  // /v2/usage/meters, so a project at its limit is not shown. Fix the page,
  // then drop the fixme.
  test.fixme("shows a project's run limit and what is left of it", async ({
    page,
  }) => {
    const api = new ApiHelper();
    await page.goto(`/app/usage?project=${api.getProjectId()}`, {
      waitUntil: "domcontentloaded",
    });
    await expect(page.getByText(/runs per day/i)).toBeVisible();
    await expect(page.getByText(/remaining/i)).toBeVisible();
  });
});
