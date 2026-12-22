import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import {
  checkUntilChecked,
  clickUntilVisible,
  fillUntil,
} from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";
import { webhookRow as webhookRowById } from "../../support/webhooks";

test.describe("Webhooks", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let webhookId: string;

  test.beforeAll(async () => {
    const endpointName = data.name("webhooks-list");
    const webhook = await data.webhook(endpointName);
    webhookId = webhook.id;
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/webhooks", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("main").getByRole("table")).toBeVisible();
  });

  const webhookRow = (page: Page) => webhookRowById(page, webhookId);

  test("lists the seeded webhook with its event type", async ({ page }) => {
    await expect(page).toHaveURL(/\/app\/webhooks/);
    await expect(webhookRow(page)).toBeVisible();
    await expect(webhookRow(page)).toContainText("run.completed");
  });

  test("table columns include endpoint info", async ({ page }) => {
    const table = page.getByRole("main").getByRole("table");
    for (const name of ["Endpoint", "Status", "Events", "Created"]) {
      await expect(
        table.getByRole("columnheader", { name, exact: true })
      ).toBeVisible();
    }
  });

  test("search narrows the list to the matching webhook and clears", async ({
    page,
  }) => {
    const search = page.getByLabel("Search");
    await expect(search).toHaveAttribute("placeholder", "Search webhooks");

    await fillUntil(search, "no-such-webhook-endpoint", () =>
      expect(webhookRow(page)).toHaveCount(0, { timeout: 2000 })
    );

    await search.fill(api.shownURL(api.fakeEndpoint()));
    await expect(webhookRow(page)).toBeVisible();

    await search.clear();
    await expect(webhookRow(page)).toBeVisible();
  });

  test("the status filter offers Active and Inactive and narrows the list", async ({
    page,
  }) => {
    const filter = page.getByRole("button", { name: "Filter" });
    await expect(filter).toBeVisible();
    await expect(filter).toBeEnabled();

    await clickUntilVisible(
      filter,
      page.getByRole("option", { name: "Status" })
    );
    await page.getByRole("option", { name: "Status" }).click();
    await page.getByRole("option", { name: "Inactive" }).click();
    await page.keyboard.press("Escape");
    await expect(webhookRow(page)).toHaveCount(0);
  });

  test("selecting the webhook shows the view and delete actions", async ({
    page,
  }) => {
    await checkUntilChecked(
      webhookRow(page).getByRole("checkbox", { name: "Select row" })
    );

    const selectionBar = (name: string) =>
      page
        .getByRole("button", { name })
        .and(page.locator("[data-slot=tooltip-trigger]"));
    await expect(selectionBar("View")).toBeVisible();
    await expect(selectionBar("Delete")).toBeVisible();
  });

  test("select all selects every row on the page", async ({ page }) => {
    const table = page.getByRole("main").getByRole("table");
    await checkUntilChecked(
      table.getByRole("checkbox", { name: "Select all" })
    );

    await expect(
      webhookRow(page).getByRole("checkbox", { name: "Select row" })
    ).toBeChecked();
  });

  test("clicking the row opens the webhook detail page", async ({ page }) => {
    await expect(webhookRow(page)).toBeVisible();
    await expect(async () => {
      await webhookRow(page).click({ timeout: 2000 });
      await expect(page).toHaveURL(new RegExp(`/app/webhooks/${webhookId}`), {
        timeout: 2000,
      });
    }).toPass({ timeout: 30_000 });
  });
});
