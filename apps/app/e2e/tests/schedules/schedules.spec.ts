import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { clickUntilVisible } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

const CRON = "17 3 * * *";

test.describe("Schedules", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let scheduleName: string;
  let jobId: string;

  test.beforeAll(async () => {
    const { job, schedule } = await data.schedule("schedules-list", CRON);
    scheduleName = schedule.name;
    jobId = job.id;
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/schedules", { waitUntil: "domcontentloaded" });
    await expect(scheduleRegion(page)).toBeVisible();
  });

  const scheduleRegion = (page: Page) =>
    page.getByRole("region", { name: "Schedules" });
  const scheduleRow = (page: Page, name = scheduleName) =>
    scheduleRegion(page).getByRole("row", { name: new RegExp(name) });

  test("lists the schedule with its cron and its next fire", async ({
    page,
  }) => {
    await expect(scheduleRow(page)).toContainText(CRON);
    await expect(scheduleRow(page)).toContainText(/in (about )?\d+/);
  });

  test("table has the expected columns", async ({ page }) => {
    const table = scheduleRegion(page).getByRole("table");
    for (const name of [
      "Name",
      "Starts a",
      "Target",
      "Cron",
      "Status",
      "Next fire",
      "Last refusal",
    ]) {
      await expect(
        table.getByRole("columnheader", { name, exact: true })
      ).toBeVisible();
    }
  });

  test("search narrows the list to the matching schedule and clears", async ({
    page,
  }) => {
    const search = page.getByLabel("Search");

    await search.fill("no-such-schedule-name");
    await expect(scheduleRow(page)).toHaveCount(0);

    await search.clear();
    await expect(scheduleRow(page)).toBeVisible();
  });

  test("the kind filter leaves out the schedules of other kinds", async ({
    page,
  }) => {
    await page.getByRole("combobox", { name: "Kind" }).selectOption("pipeline");

    await expect(scheduleRow(page)).toHaveCount(0);
  });

  test("one job has several schedules, and its page shows them all", async ({
    page,
  }) => {
    const second = await api.createSchedule({
      name: data.name("schedules-second"),
      cron: "5 4 * * *",
      target: { kind: "job", id: jobId },
    });
    data.cleanup.add(() => api.deleteSchedule(second.id));

    await page.goto(`/app/jobs/${jobId}`, { waitUntil: "domcontentloaded" });

    await expect(page.getByRole("link", { name: scheduleName })).toBeVisible();
    await expect(page.getByRole("link", { name: second.name })).toBeVisible();
  });

  test("clicking the name opens the schedule", async ({ page }) => {
    await clickUntilVisible(
      scheduleRow(page).getByRole("link", { name: scheduleName }),
      page.getByRole("heading", { name: scheduleName })
    );
  });
});
