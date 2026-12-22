import { ApiHelper, expect, test } from "../../fixtures";
import { chooseRowAction } from "../../support/row-actions";
import { TestDataFactory } from "../../support/test-data";

test("creates an environment with a secret, and never shows the value", async ({
  page,
}) => {
  const data = new TestDataFactory(new ApiHelper());
  const name = data.name("preview");
  const value = "https://preview.example.com/jobs";
  await page.goto("/app/environments", { waitUntil: "domcontentloaded" });

  await page.getByRole("button", { name: "Create environment" }).click();
  const form = page.getByRole("dialog");
  await form.getByLabel("Name").fill(name);
  await form.getByLabel("Takes variables from").selectOption("Staging");
  await form.getByRole("button", { name: "Create environment" }).click();
  await page.getByRole("row", { name }).click();
  await expect(page.getByRole("heading", { name })).toBeVisible();
  await expect(page.getByRole("link", { name: "Staging" })).toBeVisible();

  await page.getByRole("button", { name: "Add secret" }).click();
  await form.getByLabel("Name").fill("ENDPOINT_URL");
  await form.getByLabel("Value", { exact: true }).fill(value);
  await form.getByRole("button", { name: "Save" }).click();
  const secret = page.getByRole("row", { name: "ENDPOINT_URL" });
  await expect(secret).toContainText("The environment");
  expect(await page.content()).not.toContain(value);

  await chooseRowAction(secret, "Replace value");
  await form.getByLabel("New value").fill(`${value}/v2`);
  await form.getByRole("button", { name: "Save" }).click();
  await expect(page.getByText("The new value is saved.")).toBeVisible();

  await chooseRowAction(secret, "Delete");
  const confirm = page.getByRole("alertdialog");
  await confirm.getByRole("button", { name: "Delete" }).click();
  await expect(page.getByText("No secrets")).toBeVisible();
});

test("archives an environment and takes it back, and deletes only an added one", async ({
  page,
}) => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  const name = data.name("old");
  await api.request("POST", "/v2/environments", { name, slug: name });
  await page.goto("/app/environments", { waitUntil: "domcontentloaded" });
  const confirm = page.getByRole("alertdialog");

  await page.getByRole("row", { name: "Production" }).click();
  await expect(page.getByRole("button", { name: "Archive" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Delete" })).toHaveCount(0);

  await page.goto("/app/environments", { waitUntil: "domcontentloaded" });
  await page.getByRole("row", { name }).click();
  await page.getByRole("button", { name: "Archive" }).click();
  await confirm.getByRole("button", { name: "Archive" }).click();
  await expect(page.getByText("Archived", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Unarchive" }).click();
  await expect(page.getByText("In use", { exact: true })).toBeVisible();

  await page.getByRole("button", { name: "Delete" }).click();
  await confirm.getByRole("button", { name: "Delete" }).click();
  await expect(page).toHaveURL(/\/app\/environments$/);
  await expect(page.getByRole("row", { name: "Production" })).toBeVisible();
  await expect(page.getByRole("row", { name })).toHaveCount(0);
});
