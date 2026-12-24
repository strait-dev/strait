import { expect, test } from "../../fixtures";

test.describe("Passkeys", () => {
  test.slow();

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/settings", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("tabpanel", { name: "Account" })).toBeVisible();
  });

  test("the passkeys section explains passwordless sign in", async ({
    page,
  }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    await expect(panel.getByText("Passkeys", { exact: true })).toBeVisible();
    await expect(
      panel.getByText(
        "Sign in with your fingerprint, your face or a security key."
      )
    ).toBeVisible();
  });

  test("a user without passkeys sees the empty state and an add button", async ({
    page,
  }) => {
    const panel = page.getByRole("tabpanel", { name: "Account" });
    await expect(
      panel.getByText("No passkeys yet. Add one to sign in without a password.")
    ).toBeVisible();
    await expect(
      panel.getByRole("button", { name: "Add passkey" })
    ).toBeEnabled();
  });
});
