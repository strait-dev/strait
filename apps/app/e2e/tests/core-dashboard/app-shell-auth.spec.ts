import { expect, test } from "../../fixtures";
import { watchForRouteCrashes } from "../../support/route-crashes";

test.describe("Authenticated app shell", () => {
  test("shows core dashboard navigation and preserves project context", async ({
    api,
    page,
  }) => {
    const routeCrashes = watchForRouteCrashes(page);

    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });

    await expect(page.getByText("Project", { exact: true })).toBeVisible();
    for (const item of [
      "Dashboard",
      "Jobs",
      "Pipelines",
      "Runs",
      "Approvals",
      "Schedules",
      "Dead letters",
      "Events",
      "Waits",
      "Event triggers",
      "Webhooks",
    ]) {
      await expect(
        page.locator('[data-sidebar="menu-button"]', { hasText: item })
      ).toBeVisible();
    }

    await page.goto("/app/jobs", { waitUntil: "domcontentloaded" });
    await expect(page).toHaveURL(/\/app\/jobs/);
    await expect(page.getByRole("region", { name: "Jobs" })).toBeVisible();
    expect(api.getProjectId()).toBeTruthy();
    routeCrashes.assertNoCrashes();
  });

  test("keeps core dashboard navigation usable on mobile", async ({ page }) => {
    const routeCrashes = watchForRouteCrashes(page);

    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });

    await expect(page.getByText("Total runs (24h)")).toBeVisible();
    await expect(
      page.getByRole("button", { name: "Get help" }).locator("svg")
    ).toBeVisible();

    await page.goto("/app/jobs?query=__e2e_empty_mobile__", {
      waitUntil: "domcontentloaded",
    });
    await expect(page.getByRole("region", { name: "Jobs" })).toBeVisible();
    await expect(page.getByText("No jobs found")).toBeVisible();

    await page.goto("/app/pipelines", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("region", { name: "Pipelines" })).toBeVisible();
    routeCrashes.assertNoCrashes();
  });
});

test.describe("Unauthenticated app shell", () => {
  test.use({ storageState: { cookies: [], origins: [] } });

  test("redirects protected dashboard routes to login", async ({ page }) => {
    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });

    await expect(page).toHaveURL(/\/login/);
    await expect(
      page.getByRole("heading", { name: /sign in|log in/i })
    ).toBeVisible();
  });
});
