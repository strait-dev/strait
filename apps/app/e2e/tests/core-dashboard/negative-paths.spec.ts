import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { publicId } from "../../../src/lib/public-id";
import { ApiHelper, expect, test } from "../../fixtures";
import {
  cleanupIsolatedOrgProject,
  createIsolatedOrgProject,
  setE2EUserActiveProjectId,
} from "../../support/auth-db";
import { newUuid } from "../../support/ids";
import { TestDataFactory } from "../../support/test-data";

test.describe("Core dashboard negative paths", () => {
  test.describe.configure({ timeout: 180_000 });

  let api: ApiHelper;
  let data: TestDataFactory;

  test.beforeEach(() => {
    api = new ApiHelper();
    data = new TestDataFactory(api);
  });

  test.afterEach(async () => {
    await data?.cleanup.run();
  });

  // The owner is shared by tests that run at the same time, so these change the project of the limited member.
  test.describe("without access to the active project", () => {
    // Each of them puts the project of the member back when it ends.
    test.describe.configure({ mode: "default" });

    test.use({
      storageState: resolve(
        process.cwd(),
        "playwright/.auth/limited-user.json"
      ),
    });

    test.afterEach(async () => {
      await setE2EUserActiveProjectId(api.getProjectId(), "limitedUserId");
    });

    test("shows no numbers when the active project id is stale", async ({
      page,
    }) => {
      await setE2EUserActiveProjectId(
        publicId("prj", newUuid()),
        "limitedUserId"
      );

      await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });

      await expect(
        page.getByRole("heading", { name: "Dashboard" })
      ).toBeVisible();
      await expect(page.getByText("Analytics could not be loaded")).toBeVisible(
        { timeout: 15_000 }
      );
      await expect(page.getByText("n/a")).toHaveCount(3);
    });

    test("shows no jobs of a project in another organization", async ({
      page,
    }) => {
      const isolated = await createIsolatedOrgProject(api, "e2e-permission");

      try {
        await setE2EUserActiveProjectId(isolated.projectId, "limitedUserId");

        await page.goto("/app/jobs", { waitUntil: "domcontentloaded" });

        await expect(
          page.getByText(/failed|forbidden|permission|access|project/i).first()
        ).toBeVisible();
        await expect(page.getByText(isolated.projectName)).toHaveCount(0);
      } finally {
        await cleanupIsolatedOrgProject(api, isolated);
      }
    });
  });

  test("keeps disabled jobs visible and rejects manual triggers", async ({
    page,
  }) => {
    const job = await data.job("disabled-trigger", { enabled: false });

    const trigger = await api.requestRaw("POST", `/v2/jobs/${job.id}/trigger`, {
      payload: { expected: "disabled" },
    });

    expect(trigger.status).toBe(400);
    expect(String(trigger.text).toLowerCase()).toContain("disabled");

    await page.goto(`/app/jobs/${job.id}`, { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("heading", { name: job.name })).toBeVisible();
    await expect(page.getByText("Paused")).toBeVisible();
    await expect(page.getByRole("button", { name: "Resume" })).toBeVisible();
  });

  test("rejects invalid pipeline definitions before they reach the dashboard", async () => {
    const invalidPipeline = await api.requestRaw("POST", "/v2/pipelines", {
      project_id: api.getProjectId(),
      name: `e2e-invalid-pipeline-${randomUUID().slice(0, 8)}`,
      slug: `e2e-invalid-pipeline-${randomUUID().slice(0, 8)}`,
      steps: [
        {
          step_ref: "missing-job",
          job_id: publicId("job", newUuid()),
        },
      ],
    });

    expect([400, 404, 422]).toContain(invalidPipeline.status);
  });

  test("recovers from transient backend 5xx responses on dashboard refresh", async ({
    page,
  }) => {
    let interceptedStats = false;
    await page.route("**/v2/stats", (route) => {
      if (interceptedStats) {
        return route.continue();
      }
      interceptedStats = true;
      return route.fulfill({
        status: 500,
        contentType: "application/json",
        body: JSON.stringify({ error: "e2e injected stats failure" }),
      });
    });

    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });
    await expect(page.locator("body")).toBeVisible();
    await expect(
      page.getByRole("heading", { name: "Dashboard" })
    ).toBeVisible();
    await expect(
      page.getByText("Run duration by job", { exact: true })
    ).toBeVisible();
  });
});
