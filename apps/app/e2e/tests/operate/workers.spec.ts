import { ApiHelper, expect, test } from "../../fixtures";
import { TestDataFactory } from "../../support/test-data";

test("a worker opens from the list and shows the runs it was sent", async ({
  page,
}) => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  const { run } = await data.successfulJobRun("worker-page");
  const id = data.name("worker");
  const hostname = `${id}.local`;
  await api.insertWorker({ id, hostname, runId: run.id });
  await page.goto("/app/workers", { waitUntil: "domcontentloaded" });

  const row = page.getByRole("row", { name: hostname });
  await expect(row).toContainText("Connected");
  await row.click();

  await expect(page.getByRole("heading", { name: hostname })).toBeVisible();
  await expect(page.getByRole("button", { name: "Disconnect" })).toBeVisible();
  const task = page.getByRole("row", { name: "Completed" });
  await expect(task).toContainText("1.2s");
  await task.getByRole("link").click();
  await expect(page).toHaveURL(new RegExp(`/app/runs/${run.id}`));
});
