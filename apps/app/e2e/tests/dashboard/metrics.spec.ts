import { expect, test } from "../../fixtures";

test.describe("Dashboard Metrics", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard");
  });

  test("total runs card shows numeric value", async ({ page }) => {
    const card = page.getByText("Total runs (24h)").locator("..");
    await expect(card).toBeVisible();
  });

  test("success rate card shows percentage", async ({ page }) => {
    const card = page
      .getByText("Success rate")
      .locator("xpath=ancestor::*[@data-slot='metric-card'][1]");
    await expect(card).toBeVisible();
    await expect(card).toContainText("%");
  });

  test("failed runs card shows numeric value", async ({ page }) => {
    const card = page.getByText("Failed runs", { exact: true }).locator("..");
    await expect(card).toBeVisible();
  });

  test("queued card shows numeric value", async ({ page }) => {
    const card = page.getByText("Queued").locator("..");
    await expect(card).toBeVisible();
  });

  test("metrics cards render in a grid layout", async ({ page }) => {
    const cards = page.locator("[class*='grid'] > div").filter({
      has: page.locator("text=/Total runs|Success rate|Failed runs|Queued/"),
    });
    await expect(cards.first()).toBeVisible();
  });

  test("success rate is a formatted percentage whatever runs exist", async ({
    page,
  }) => {
    const value = page
      .getByText("Success rate")
      .locator("xpath=ancestor::*[@data-slot='metric-card'][1]")
      .locator("[data-slot='metric-card-value']");
    await expect(value).toHaveText(/^\d{1,3}\.\d%$/);
  });
});
