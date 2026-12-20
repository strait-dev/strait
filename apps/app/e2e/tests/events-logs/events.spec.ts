import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { clickUntilVisible } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Events", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  const eventsRegion = (page: Page) =>
    page.getByRole("region", { name: "Events", exact: true });

  test("lists an event that came in and shows what it did", async ({
    page,
  }) => {
    const key = data.name("events-list");
    await api.sendEvent(key, { approved: true });

    await page.goto("/app/events", { waitUntil: "domcontentloaded" });
    const row = eventsRegion(page).getByRole("row", { name: new RegExp(key) });
    await expect(row).toBeVisible();

    await clickUntilVisible(
      row,
      page.getByRole("region", { name: "What it did" })
    );
    await expect(page.getByRole("region", { name: "Payload" })).toContainText(
      "approved"
    );
  });

  test("sends an event from the page", async ({ page }) => {
    const key = data.name("events-send");
    await page.goto("/app/events", { waitUntil: "domcontentloaded" });

    const dialog = page.getByRole("dialog");
    await clickUntilVisible(
      page.getByRole("button", { name: "Send event" }),
      dialog
    );
    await dialog.getByPlaceholder("order-42").fill(key);
    await dialog.getByRole("button", { name: "Send event" }).click();

    await expect(
      eventsRegion(page).getByRole("row", { name: new RegExp(key) })
    ).toBeVisible();
  });
});
