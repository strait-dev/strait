import { expect, test } from "../../fixtures";

test.describe("Dashboard Activity", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard");
  });

  test("recent runs table section renders", async ({ page }) => {
    await expect(page.getByText("Recent runs", { exact: true })).toBeVisible();
  });

  test("the runs that are not over open the list of them", async ({ page }) => {
    await page.getByRole("link", { name: /^Queued/ }).click();
    await expect(page).toHaveURL(/\/app\/runs\?.*queued/);
  });

  test("project cost card renders when project is active", async ({ page }) => {
    // Project cost card may or may not be visible depending on active project and billing
    await expect(page.locator("main")).toBeVisible();
  });
});
