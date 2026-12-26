import { expect, test } from "../../fixtures";
import { fillUntil } from "../../support/navigation";

test.describe("Two-factor authentication", () => {
  test.slow();

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/settings", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("tabpanel", { name: "Account" })).toBeVisible();
  });

  test("the section explains two-factor authentication and offers to enable it", async ({
    page,
  }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    await expect(
      panel.getByText("Two-factor authentication", { exact: true })
    ).toBeVisible();
    await expect(
      panel.getByText(
        "Add an extra layer of security by enabling two-factor authentication."
      )
    ).toBeVisible();
    await expect(
      panel.getByText(
        "The code is asked only when you sign in with your password."
      )
    ).toBeVisible();
    await expect(
      panel.getByRole("button", { name: "Enable 2FA" })
    ).toBeVisible();
  });

  test("enabling needs the account password first", async ({ page }) => {
    const enable = page.getByRole("button", { name: "Enable 2FA" });
    const password = page.getByRole("textbox", {
      name: "Password",
      exact: true,
    });
    await expect(enable).toBeDisabled();

    await fillUntil(password, "an-account-password", async () => {
      await expect(enable).toBeEnabled({ timeout: 2000 });
    });

    await password.clear();
    await expect(enable).toBeDisabled();
  });
});
