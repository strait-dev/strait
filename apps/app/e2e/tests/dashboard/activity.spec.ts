import { expect, test } from "../../fixtures";

test.describe("Dashboard Activity", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard");
  });

  test("recent runs table section renders", async ({ page }) => {
    await expect(page.getByText("Recent runs", { exact: true })).toBeVisible();
  });

  test("live activity feed section renders", async ({ page }) => {
    await expect(
      page.getByText("Live activity", { exact: true })
    ).toBeVisible();
  });
});
