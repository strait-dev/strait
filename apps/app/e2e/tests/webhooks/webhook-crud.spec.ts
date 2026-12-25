import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { checkUntilChecked, selectTab } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";
import { webhookRow } from "../../support/webhooks";

test.describe("Webhook CRUD", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);

  test.afterEach(async () => {
    await data.cleanup.run();
  });

  /** Seed a webhook whose endpoint carries a unique name. */
  async function seedWebhook(prefix: string) {
    const webhookUrl = api.fakeEndpoint(`/echo?name=${data.name(prefix)}`);
    const webhook = await api.createWebhook({
      webhook_url: webhookUrl,
      event_types: ["run.completed"],
    });
    data.cleanup.add(() =>
      api.deleteWebhook(webhook.id).catch(() => undefined)
    );
    return { id: webhook.id, webhookUrl };
  }

  async function openList(page: Page) {
    await page.goto("/app/webhooks", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("main").getByRole("table")).toBeVisible();
  }

  async function selectAndAskToDelete(page: Page, id: string) {
    await checkUntilChecked(
      webhookRow(page, id).getByRole("checkbox", {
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
    const { id } = await seedWebhook("webhook-delete");
    await openList(page);
    await expect(webhookRow(page, id)).toBeVisible();

    const dialog = await selectAndAskToDelete(page, id);
    await dialog.getByRole("button", { name: "Delete" }).click();

    await expect(webhookRow(page, id)).toHaveCount(0);
    await expect(async () => {
      const remaining = await api.listWebhooks();
      expect(remaining.data.map((webhook) => webhook.id)).not.toContain(id);
    }).toPass({ timeout: 10_000 });
  });

  test("canceling the delete confirmation keeps the webhook", async ({
    page,
  }) => {
    const { id } = await seedWebhook("webhook-keep");
    await openList(page);

    const dialog = await selectAndAskToDelete(page, id);
    await dialog.getByRole("button", { name: "Cancel" }).click();

    await expect(dialog).toBeHidden();
    await expect(webhookRow(page, id)).toBeVisible();
    const remaining = await api.listWebhooks();
    expect(remaining.data.map((webhook) => webhook.id)).toContain(id);
  });

  test("opening the webhook shows its endpoint", async ({ page }) => {
    const { id, webhookUrl } = await seedWebhook("webhook-detail");
    await openList(page);

    await expect(webhookRow(page, id)).toBeVisible();
    await expect(async () => {
      await webhookRow(page, id).click({ timeout: 2000 });
      await expect(page).toHaveURL(new RegExp(`/app/webhooks/${id}`), {
        timeout: 2000,
      });
    }).toPass({ timeout: 30_000 });
    await expect(page.getByRole("main")).toContainText(
      api.shownURL(webhookUrl)
    );
  });

  test("the runs of a webhook can be narrowed", async ({ page }) => {
    const { id } = await seedWebhook("webhook-runs");
    await page.goto(`/app/webhooks/${id}`, { waitUntil: "domcontentloaded" });
    await selectTab(page, "Settings");

    const jobRuns = page.getByRole("checkbox", { name: "Job runs" });
    await expect(jobRuns).toBeChecked();
    await jobRuns.click();
    await page.getByRole("button", { name: "Save" }).click();
    await expect(page.getByText("Webhook changed.")).toBeVisible();

    await page.reload({ waitUntil: "domcontentloaded" });
    await selectTab(page, "Settings");
    await expect(jobRuns).not.toBeChecked();
    await expect(
      page.getByRole("checkbox", { name: "Pipeline runs" })
    ).toBeChecked();
  });
});
