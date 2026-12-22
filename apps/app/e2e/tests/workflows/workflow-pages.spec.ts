import { ApiHelper, expect, test } from "../../fixtures";

test("a workflow opens from the list, and can be turned off, archived and taken back", async ({
  page,
}) => {
  const { id: run, workflow } = await new ApiHelper().insertWorkflowRun({
    state: "completed",
    seconds: 10,
    steps: [{ name: "only", from: 0, to: 10 }],
  });

  await page.goto("/app/workflows", { waitUntil: "domcontentloaded" });
  await page.getByRole("cell", { name: "e2e-" }).first().click();
  await expect(page).toHaveURL(/\/app\/workflows\/wf_/);

  await page.goto(`/app/workflows/${workflow}`, {
    waitUntil: "domcontentloaded",
  });
  const main = page.getByRole("main");
  await expect(main.getByRole("heading", { name: "checkout" })).toBeVisible();
  await expect(main.getByRole("link", { name: run.slice(-8) })).toBeVisible();

  await main.getByRole("button", { name: "Turn off" }).click();
  await expect(main.getByText("takes no triggers")).toBeVisible();
  await expect(main.getByRole("button", { name: "Trigger" })).toHaveCount(0);
  await main.getByRole("button", { name: "Turn on" }).click();
  await expect(main.getByRole("button", { name: "Trigger" })).toBeVisible();

  await main.getByRole("button", { name: "Archive", exact: true }).click();
  await expect(main.getByText("Archived", { exact: true })).toBeVisible();
  await main.getByRole("button", { name: "Unarchive" }).click();
  await expect(main.getByRole("button", { name: "Trigger" })).toBeVisible();
});

test("a trigger from the page starts a run with the input and opens it", async ({
  page,
}) => {
  const api = new ApiHelper();
  const { workflow } = await api.insertWorkflowRun({
    state: "completed",
    seconds: 1,
    steps: [],
  });
  await page.goto(`/app/workflows/${workflow}`, {
    waitUntil: "domcontentloaded",
  });

  await page.getByRole("button", { name: "Trigger" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Input (JSON)").fill("{");
  await expect(dialog.getByText("This is not valid JSON.")).toBeVisible();
  await expect(
    dialog.getByRole("button", { name: "Start run" })
  ).toBeDisabled();
  await dialog.getByLabel("Input (JSON)").fill('{"order":7}');
  await dialog.getByRole("button", { name: "Start run" }).click();

  await expect(page).toHaveURL(/\/app\/runs\/run_/);
  const started = await api.getRun(page.url().split("/").at(-1) ?? "");
  expect(started).toMatchObject({ payload: { order: 7 } });
  await api.cancelRun(started.id).catch(() => undefined);
});
