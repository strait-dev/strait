import { ApiHelper, expect, test } from "../../fixtures";
import { clickUntilVisible } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

let api: ApiHelper;
let data: TestDataFactory;
let scheduleId: string;
let scheduleName: string;

import {
  expectNotFoundOnLoad,
  expectNotFoundOnNavigation,
} from "../../support/not-found";

test.describe("Schedule detail page", () => {
  test.describe.configure({ timeout: 120_000 });
  test.setTimeout(120_000);

  test.beforeAll(async () => {
    api = new ApiHelper();
    data = new TestDataFactory(api);

    const { schedule } = await data.schedule("schedule-detail", "*/10 * * * *");
    scheduleId = schedule.id;
    scheduleName = schedule.name;
  });

  test.afterAll(async () => {
    await data?.cleanup.run();
  });

  test("renders its configuration and the runs it started", async ({
    page,
  }) => {
    await page.goto(`/app/schedules/${scheduleId}`, {
      waitUntil: "domcontentloaded",
    });

    await expect(
      page.getByRole("heading", { name: scheduleName })
    ).toBeVisible();
    await expect(page.getByText("*/10 * * * *")).toBeVisible();
    await expect(page.getByText("That of the project")).toBeVisible();
    await expect(
      page.getByRole("region", { name: "Runs it started" })
    ).toBeVisible();
  });

  test("pauses with a reason and resumes", async ({ page }) => {
    await page.goto(`/app/schedules/${scheduleId}`, {
      waitUntil: "domcontentloaded",
    });

    const dialog = page.getByRole("dialog");
    await clickUntilVisible(
      page.getByRole("button", { name: "Pause" }),
      dialog
    );
    await dialog.getByLabel("Reason").fill("Moving hosts");
    await dialog.getByRole("button", { name: "Pause schedule" }).click();
    await expect(page.getByText("Paused: Moving hosts")).toBeVisible();

    await page.getByRole("button", { name: "Resume" }).click();
    await expect(page.getByRole("button", { name: "Pause" })).toBeVisible();
    expect((await api.getSchedule(scheduleId)).paused_at).toBeNull();
  });

  test("REST-264 shows not-found state for invalid schedule IDs", async ({
    page,
  }) => {
    await expectNotFoundOnLoad(
      page,
      "/app/schedules/not-a-real-schedule",
      "Schedule not found"
    );
  });

  test("REST-264 shows not-found state on a client navigation", async ({
    page,
  }) => {
    await expectNotFoundOnNavigation(page, {
      from: "/app/schedules",
      path: "/app/schedules/not-a-real-schedule",
      title: "Schedule not found",
    });
  });
});
