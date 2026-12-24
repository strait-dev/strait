import { expect, test } from "../../fixtures";

test.describe("Dashboard Smoke", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard");
  });

  test("dashboard page loads for authenticated user", async ({ page }) => {
    await expect(page).toHaveURL(/\/app\/dashboard/);
    await expect(page.locator("main")).toBeVisible();
  });

  test("headline numbers are visible", async ({ page }) => {
    for (const label of [
      "Success rate",
      "Failed runs",
      "Finished runs",
      "p95 duration",
    ]) {
      await expect(page.getByText(label, { exact: true })).toBeVisible();
    }
  });

  test("failures, live counts and recent runs render", async ({ page }) => {
    for (const title of ["What is failing", "Right now", "Recent runs"]) {
      await expect(page.getByText(title, { exact: true })).toBeVisible();
    }
  });
});
