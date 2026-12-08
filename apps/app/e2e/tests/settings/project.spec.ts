import { expect, test } from "../../fixtures";
import { selectTab } from "../../support/navigation";

test.describe("Settings - tabs and linked accounts", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/settings", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("tablist")).toBeVisible();
  });

  test("the account tab is selected by default", async ({ page }) => {
    await expect(page.getByRole("tab", { name: "Account" })).toHaveAttribute(
      "aria-selected",
      "true"
    );
    await expect(page.getByRole("tabpanel", { name: "Account" })).toBeVisible();
  });

  test("the authorized apps tab shows the empty state", async ({ page }) => {
    await selectTab(page, "Authorized apps");

    const panel = page.getByRole("tabpanel", { name: "Authorized apps" });
    await expect(panel).toBeVisible();
    await expect(panel).toContainText("No authorized applications");
  });

  test("linked accounts offers Google and GitHub as not connected", async ({
    page,
  }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    await expect(
      panel.getByText("Linked accounts", { exact: true })
    ).toBeVisible();
    const accounts = panel
      .getByRole("list")
      .filter({ hasText: "Google" })
      .filter({ hasText: "GitHub" });
    await expect(accounts.getByText("Not connected")).toHaveCount(2);
    await expect(accounts.getByRole("button", { name: "Link" })).toHaveCount(2);
  });
});
