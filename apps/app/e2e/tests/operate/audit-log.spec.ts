import { readFile } from "node:fs/promises";
import { ApiHelper, expect, test } from "../../fixtures";
import { TestDataFactory } from "../../support/test-data";

test("finds a change by its kind, opens it, exports the log and checks it", async ({
  page,
}) => {
  const api = new ApiHelper();
  const name = new TestDataFactory(api).name("audited");
  const created = await api.request<{ id: string }>(
    "POST",
    "/v2/environments",
    { name, slug: name }
  );
  await page.goto("/app/audit-log", { waitUntil: "domcontentloaded" });

  await page.getByLabel("Kind").selectOption("Environments");
  await expect(page).toHaveURL(/resource=environment/);
  const row = page.getByRole("row", { name: created.id });
  await expect(row).toContainText("environment.created");
  await row.click();
  const entry = page.getByRole("dialog");
  await expect(entry).toContainText(created.id);
  await expect(entry).toContainText(name);
  await page.keyboard.press("Escape");

  const download = page.waitForEvent("download");
  await page.getByRole("button", { name: "Export CSV" }).click();
  const file = await readFile(await (await download).path(), "utf8");
  expect(file).toContain(name);
  expect(file).not.toContain("job.created");

  // Last, because the API checks the log of a project once a minute.
  await page.getByRole("button", { name: "Check the log" }).click();
  await expect(page.getByText("The log is intact")).toBeVisible();
});
