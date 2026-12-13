import { expect, test } from "../../fixtures";
import { fillUntil } from "../../support/navigation";

const E2E_USER_NAME = "E2E Test User";
const E2E_USER_EMAIL = "e2e-owner@example.com";

test.describe("Settings - Account", () => {
  test.slow();

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/settings", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("tabpanel", { name: "Account" })).toBeVisible();
  });

  test("shows the signed-in user's name and email", async ({ page }) => {
    await expect(page).toHaveURL(/\/app\/settings/);
    await expect(page.getByRole("textbox", { name: "Full name" })).toHaveValue(
      E2E_USER_NAME
    );
    await expect(
      page.getByPlaceholder("Enter your email", { exact: true })
    ).toHaveValue(E2E_USER_EMAIL);
  });

  test("lists every account section", async ({ page }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    for (const section of [
      "Your data",
      "Change password",
      "Two-factor authentication",
      "Linked accounts",
      "Passkeys",
      "Active sessions",
      "Delete account",
    ]) {
      await expect(
        panel.getByText(section, { exact: true }).first()
      ).toBeVisible();
    }
  });

  test("editing the name enables save and cancel restores it", async ({
    page,
  }) => {
    const name = page.getByRole("textbox", { name: "Full name" });
    const save = page.getByRole("button", { name: "Save changes" });
    const cancel = page.getByRole("button", { name: "Cancel" }).first();

    await expect(save).toBeDisabled();
    await fillUntil(name, `${E2E_USER_NAME} edited`, async () => {
      await expect(save).toBeEnabled({ timeout: 2000 });
    });

    await cancel.click();

    await expect(name).toHaveValue(E2E_USER_NAME);
    await expect(save).toBeDisabled();
  });

  test("change password stays disabled until the form is filled", async ({
    page,
  }) => {
    const change = page.getByRole("button", { name: "Change password" });
    await expect(change).toBeDisabled();

    await fillUntil(
      page.getByRole("textbox", { name: "Current password" }).first(),
      "current-password-123",
      async () => {
        await expect(
          page.getByRole("textbox", { name: "Current password" }).first()
        ).toHaveValue("current-password-123", { timeout: 2000 });
      }
    );
    await page
      .getByRole("textbox", { name: "New password" })
      .fill("new-pass-12345");
    await page
      .getByRole("textbox", { name: "Confirm password" })
      .fill("new-pass-12345");

    await expect(change).toBeEnabled();
  });
});
