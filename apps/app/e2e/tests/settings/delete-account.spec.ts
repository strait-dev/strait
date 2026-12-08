import { expect, test } from "../../fixtures";

const E2E_USER_EMAIL = "e2e-owner@example.com";

test.describe("Delete account", () => {
  test.slow();

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/settings", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("tabpanel", { name: "Account" })).toBeVisible();
  });

  test("the section warns that deletion is permanent", async ({ page }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    await expect(
      panel.getByText("Delete account", { exact: true })
    ).toBeVisible();
    await expect(panel.getByRole("alert")).toContainText(
      "This action is irreversible and all your data will be permanently lost."
    );
  });

  test("the delete button stays disabled until the form is filled", async ({
    page,
  }) => {
    await expect(
      page.getByRole("button", { name: "Delete my account" })
    ).toBeDisabled();
  });

  test("a filled form opens a confirmation that can be canceled", async ({
    page,
  }) => {
    const deleteButton = page.getByRole("button", {
      name: "Delete my account",
    });
    const email = page.getByLabel("Confirm your email");
    const password = page.getByPlaceholder("Enter your current password");
    const confirmation = page.getByRole("checkbox", {
      name: "I confirm that I want to delete my account",
    });

    // The form is controlled by React, so the whole fill is repeated until
    // the button reflects it rather than trusting the first attempt.
    await expect(async () => {
      await email.fill(E2E_USER_EMAIL);
      await password.fill("not-the-real-password");
      await confirmation.check({ timeout: 2000 });
      await expect(deleteButton).toBeEnabled({ timeout: 2000 });
    }).toPass({ timeout: 30_000 });

    await deleteButton.click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText(
      "Are you sure you want to delete your account?"
    );

    await dialog.getByRole("button", { name: "Cancel" }).click();
    await expect(dialog).toBeHidden();
    await expect(page).toHaveURL(/\/app\/settings/);
  });
});
