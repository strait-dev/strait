import { expect, test } from "../../fixtures";

test.describe("Session management", () => {
  test.slow();

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/settings", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("tabpanel", { name: "Account" })).toBeVisible();
  });

  test("the active sessions section lists the current session", async ({
    page,
  }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    await expect(
      panel.getByText("Active sessions", { exact: true })
    ).toBeVisible();
    await expect(panel.getByText(/\(current\)/)).toBeVisible();
  });

  test("the section offers to sign out everywhere", async ({ page }) => {
    await expect(
      page.getByRole("button", { name: "Sign out everywhere" })
    ).toBeEnabled();
  });
});
