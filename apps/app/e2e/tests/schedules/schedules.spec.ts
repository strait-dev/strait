import { ApiHelper, expect, test } from "../../fixtures";
import { checkUntilChecked, clickUntilVisible } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Schedules", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let scheduleName: string;
  let scheduleCron: string;

  test.beforeAll(async () => {
    scheduleName = data.name("schedules-list");
    scheduleCron = "17 3 * * *";
    const schedule = await api.createSchedule({
      name: scheduleName,
      endpoint_url: api.fakeEndpoint("/success"),
      cron: scheduleCron,
    });
    data.cleanup.add(() => api.deleteSchedule(schedule.id));
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/schedules", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("region", { name: "Schedules" })).toBeVisible();
  });

  const scheduleRegion = (page: import("@playwright/test").Page) =>
    page.getByRole("region", { name: "Schedules" });
  const scheduleRow = (page: import("@playwright/test").Page) =>
    scheduleRegion(page).getByRole("row", { name: new RegExp(scheduleName) });

  test("lists the seeded schedule with its cron expression", async ({
    page,
  }) => {
    await expect(page).toHaveURL(/\/app\/schedules/);
    await expect(scheduleRow(page)).toBeVisible();
    await expect(scheduleRow(page)).toContainText(scheduleCron);
  });

  test("table columns include schedule info", async ({ page }) => {
    const table = scheduleRegion(page).getByRole("table");
    for (const name of ["Name", "Schedule", "Status", "Last updated"]) {
      await expect(
        table.getByRole("columnheader", { name, exact: true })
      ).toBeVisible();
    }
  });

  test("search narrows the list to the matching schedule and clears", async ({
    page,
  }) => {
    const search = page.getByLabel("Search");
    await expect(search).toHaveAttribute("placeholder", "Search schedules");

    await search.fill("no-such-schedule-name");
    await expect(scheduleRow(page)).toHaveCount(0);

    await search.fill(scheduleName);
    await expect(scheduleRow(page)).toBeVisible();

    await search.clear();
    await expect(scheduleRow(page)).toBeVisible();
  });

  test("the status filter offers Enabled and Disabled and narrows the list", async ({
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
    await page.getByRole("option", { name: "Disabled" }).click();
    await page.keyboard.press("Escape");
    await expect(scheduleRow(page)).toHaveCount(0);
  });

  test("selecting the schedule shows the view, trigger and pause actions", async ({
    page,
  }) => {
    await checkUntilChecked(
      scheduleRow(page).getByRole("checkbox", { name: "Select row" })
    );

    const selectionBar = (name: string) =>
      page
        .getByRole("button", { name })
        .and(page.locator("[data-slot=tooltip-trigger]"));
    await expect(selectionBar("View")).toBeVisible();
    await expect(selectionBar("Trigger")).toBeVisible();
    await expect(selectionBar("Pause")).toBeVisible();
  });

  test("clicking the row opens the schedule sheet", async ({ page }) => {
    const sheet = page.getByRole("dialog");
    await clickUntilVisible(scheduleRow(page), sheet);
    await expect(sheet).toContainText(scheduleName);
    await expect(sheet).toContainText(scheduleCron);
  });
});
