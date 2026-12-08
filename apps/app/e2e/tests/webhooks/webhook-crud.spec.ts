import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { checkUntilChecked } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Webhook CRUD", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);

  test.afterEach(async () => {
    await data.cleanup.run();
  });

  /** Seed a webhook whose endpoint carries a unique name the row can be found by. */
  async function seedWebhook(prefix: string) {
    const endpointName = data.name(prefix);
    const webhook = await api.createWebhook({
      webhook_url: api.fakeEndpoint(`/echo?name=${endpointName}`),
      event_types: ["run.completed"],
    });
    data.cleanup.add(() =>
      api.deleteWebhook(webhook.id).catch(() => undefined)
    );
    return { id: webhook.id, endpointName };
  }

  async function openList(page: Page) {
    await page.goto("/app/webhooks", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("main").getByRole("table")).toBeVisible();
  }

  const webhookRow = (page: Page, endpointName: string) =>
    page.getByRole("main").getByRole("row", { name: new RegExp(endpointName) });

  async function selectAndAskToDelete(page: Page, endpointName: string) {
    await checkUntilChecked(
      webhookRow(page, endpointName).getByRole("checkbox", {
        name: "Select row",
      })
    );
    await page
      .getByRole("button", { name: "Delete" })
      .and(page.locator("[data-slot=tooltip-trigger]"))
      .click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toBeVisible();
    await expect(dialog).toContainText("Delete webhook?");
    return dialog;
  }

  test("deleting the selected webhook removes it from the list and the API", async ({
    page,
  }) => {
    const { id, endpointName } = await seedWebhook("webhook-delete");
    await openList(page);
    await expect(webhookRow(page, endpointName)).toBeVisible();

    const dialog = await selectAndAskToDelete(page, endpointName);
    await dialog.getByRole("button", { name: "Delete" }).click();

    await expect(webhookRow(page, endpointName)).toHaveCount(0);
    await expect(async () => {
      const remaining = await api.listWebhooks({ limit: 100 });
      expect(remaining.data.map((webhook) => webhook.id)).not.toContain(id);
    }).toPass({ timeout: 10_000 });
  });

  test("canceling the delete confirmation keeps the webhook", async ({
    page,
  }) => {
    const { id, endpointName } = await seedWebhook("webhook-keep");
    await openList(page);

    const dialog = await selectAndAskToDelete(page, endpointName);
    await dialog.getByRole("button", { name: "Cancel" }).click();

    await expect(dialog).toBeHidden();
    await expect(webhookRow(page, endpointName)).toBeVisible();
    const remaining = await api.listWebhooks({ limit: 100 });
    expect(remaining.data.map((webhook) => webhook.id)).toContain(id);
  });

  test("opening the webhook shows its endpoint", async ({ page }) => {
    const { id, endpointName } = await seedWebhook("webhook-detail");
    await openList(page);

    await expect(webhookRow(page, endpointName)).toBeVisible();
    await expect(async () => {
      await webhookRow(page, endpointName).click({ timeout: 2000 });
      await expect(page).toHaveURL(new RegExp(`/app/webhooks/${id}`), {
        timeout: 2000,
      });
    }).toPass({ timeout: 30_000 });
    await expect(page.getByRole("main")).toContainText(endpointName);
  });
});
