import { ApiHelper, expect, test } from "../../fixtures";
import { TestDataFactory } from "../../support/test-data";

test("creates a channel, turns it off and on, and deletes it", async ({
  page,
}) => {
  const api = new ApiHelper();
  const name = new TestDataFactory(api).name("alerts");
  await page.goto("/app/notifications", { waitUntil: "domcontentloaded" });

  await page.getByRole("button", { name: "Create channel" }).click();
  const form = page.getByRole("dialog");
  await form.getByRole("button", { name: "Create channel" }).click();
  await expect(form.getByText("Enter a name.")).toBeVisible();
  await form.getByLabel("Name").fill(name);
  await form.getByLabel("Send to").selectOption("Webhook");
  await form.getByLabel("URL").fill(api.fakeEndpoint());
  await form.getByRole("button", { name: "Create channel" }).click();

  const row = page.getByRole("row", { name });
  await expect(row.getByText("On", { exact: true })).toBeVisible();
  await row.getByRole("button", { name: "Turn off" }).click();
  await expect(row.getByText("Off", { exact: true })).toBeVisible();
  await row.getByRole("button", { name: "Turn on" }).click();
  await expect(row.getByText("On", { exact: true })).toBeVisible();

  await row.getByRole("button", { name: "Delete" }).click();
  await page
    .getByRole("alertdialog")
    .getByRole("button", { name: "Delete" })
    .click();
  await expect(row).toHaveCount(0);
});
