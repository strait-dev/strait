import type { Page } from "@playwright/test";
import { expect, test } from "../../fixtures";

test.describe("Command palette", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });
  });

  const palette = (page: Page) =>
    page.getByRole("dialog", { name: "Command palette" });

  /** The shortcut listener attaches after hydration, so press it until the palette opens. */
  async function openWithShortcut(page: Page) {
    await expect(async () => {
      await page.keyboard.press("ControlOrMeta+k");
      await expect(palette(page)).toBeVisible({ timeout: 2000 });
    }).toPass({ timeout: 30_000 });
  }

  test("opens with the keyboard shortcut and focuses the search input", async ({
    page,
  }) => {
    await openWithShortcut(page);

    await expect(
      page.getByRole("combobox", { name: "Command search" })
    ).toBeFocused();
  });

  test("escape closes the palette", async ({ page }) => {
    await openWithShortcut(page);

    await page.keyboard.press("Escape");

    await expect(palette(page)).toBeHidden();
  });

  test("choosing a command navigates to its page", async ({ page }) => {
    await openWithShortcut(page);

    await page.keyboard.type("webhooks");
    await page
      .getByRole("option", { name: /webhooks/i })
      .first()
      .click();

    await expect(page).toHaveURL(/\/app\/webhooks/);
  });
});
