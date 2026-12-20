import { expect, test } from "../../fixtures";

test.describe("Device authorization", () => {
  test("names the project and what the key may do", async ({ page }) => {
    await page.goto("/device?code=TEST-CODE");
    await expect(page.getByText("TEST-CODE")).toBeVisible({ timeout: 10_000 });
    await expect(page.getByText("Organization", { exact: true })).toBeVisible();
    await expect(page.getByText("What the key may do")).toBeVisible();
    await expect(page.getByText("Trigger jobs")).toBeVisible();
  });

  test("page renders without crashing", async ({ page }) => {
    await page.goto("/device");
    await expect(page.locator("body")).toBeVisible();
  });

  test("unauthenticated access redirects to login", async ({ browser }) => {
    const context = await browser.newContext({
      storageState: { cookies: [], origins: [] },
    });
    const page = await context.newPage();
    await page.goto("/device?code=TEST");
    await expect(page).toHaveURL(/login/);
    await context.close();
  });
});
