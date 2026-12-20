import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { clickUntilVisible, fillUntil } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Waits", () => {
  test.describe.configure({ timeout: 120_000 });

  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let eventKey: string;
  let otherEventKey: string;

  /** Park a pipeline run on a wait_for_event step so the list has a wait. */
  async function seedWaitingEvent(prefix: string) {
    const key = data.name(prefix);
    const pipeline = await api.createPipeline({
      name: data.name(`${prefix}-pipeline`),
      steps: [
        {
          step_ref: "await-event",
          step_type: "wait_for_event",
          event_key: key,
          event_timeout_secs: 300,
        },
      ],
    });
    data.cleanup.add(() => api.deletePipeline(pipeline.id));
    const pipelineRun = await api.triggerPipeline(pipeline.id, {
      source: "waits-e2e",
      event_key: key,
    });
    data.cleanup.add(() =>
      api.sendEvent(key, { cleanup: true }).catch(() => undefined)
    );
    await api.waitForWait(
      (event) =>
        event.event_key === key &&
        event.pipeline_run_id === pipelineRun.id &&
        event.status === "waiting",
      60_000
    );
    return key;
  }

  test.beforeAll(async () => {
    test.setTimeout(120_000);
    eventKey = await seedWaitingEvent("waits-a");
    otherEventKey = await seedWaitingEvent("waits-b");
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/waits", { waitUntil: "domcontentloaded" });
    await expect(waitsRegion(page).getByRole("table")).toBeVisible();
  });

  const waitsRegion = (page: Page) =>
    page.getByRole("region", { name: "Waits" });
  const waitRow = (page: Page, key: string) =>
    waitsRegion(page).getByRole("row", { name: new RegExp(key) });

  test("lists the seeded waits with their status", async ({ page }) => {
    await expect(page).toHaveURL(/\/app\/waits/);
    await expect(waitRow(page, eventKey)).toBeVisible();
    await expect(waitRow(page, eventKey)).toContainText(/waiting/i);
    await expect(waitRow(page, otherEventKey)).toBeVisible();
  });

  test("table has the expected columns", async ({ page }) => {
    const table = waitsRegion(page).getByRole("table");
    for (const name of [
      "Status",
      "Event key",
      "Source",
      "Type",
      "Waiting since",
    ]) {
      await expect(
        table.getByRole("columnheader", { name, exact: true })
      ).toBeVisible();
    }
  });

  test("search narrows the list to the matching wait and clears", async ({
    page,
  }) => {
    const search = page.getByLabel("Search");
    await expect(search).toHaveAttribute("placeholder", "Search waits");

    await fillUntil(search, eventKey, async () => {
      await expect(waitRow(page, otherEventKey)).toHaveCount(0, {
        timeout: 2000,
      });
    });
    await expect(waitRow(page, eventKey)).toBeVisible();

    await search.clear();
    await expect(waitRow(page, otherEventKey)).toBeVisible();
  });

  test("clicking a row expands its detail and close hides it", async ({
    page,
  }) => {
    const detail = page.getByRole("button", { name: "Close" });
    await clickUntilVisible(waitRow(page, eventKey), detail);
    await expect(
      page.getByRole("paragraph").filter({ hasText: eventKey })
    ).toBeVisible();

    await detail.click();

    await expect(detail).toBeHidden();
  });
});
