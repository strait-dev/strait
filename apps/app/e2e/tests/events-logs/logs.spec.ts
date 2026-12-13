import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { clickUntilVisible, fillUntil } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Logs", () => {
  test.describe.configure({ timeout: 120_000 });

  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let eventKey: string;
  let otherEventKey: string;

  /** Park a workflow run on a wait_for_event step so the logs list has a waiting event. */
  async function seedWaitingEvent(prefix: string) {
    const key = data.name(prefix);
    const workflow = await api.createWorkflow({
      name: data.name(`${prefix}-workflow`),
      steps: [
        {
          step_ref: "await-event",
          step_type: "wait_for_event",
          event_key: key,
          event_timeout_secs: 300,
        },
      ],
    });
    data.cleanup.add(() => api.deleteWorkflow(workflow.id));
    const workflowRun = await api.triggerWorkflow(workflow.id, {
      source: "logs-e2e",
      event_key: key,
    });
    data.cleanup.add(() =>
      api.sendEvent(key, { cleanup: true }).catch(() => undefined)
    );
    await api.waitForEventTrigger(
      (event) =>
        event.event_key === key &&
        event.workflow_run_id === workflowRun.id &&
        event.status === "waiting",
      60_000
    );
    return key;
  }

  test.beforeAll(async () => {
    test.setTimeout(120_000);
    eventKey = await seedWaitingEvent("logs-a");
    otherEventKey = await seedWaitingEvent("logs-b");
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/logs", { waitUntil: "domcontentloaded" });
    await expect(logsRegion(page).getByRole("table")).toBeVisible();
  });

  const logsRegion = (page: Page) => page.getByRole("region", { name: "Logs" });
  const logRow = (page: Page, key: string) =>
    logsRegion(page).getByRole("row", { name: new RegExp(key) });

  test("lists the seeded events with their status", async ({ page }) => {
    await expect(page).toHaveURL(/\/app\/logs/);
    await expect(logRow(page, eventKey)).toBeVisible();
    await expect(logRow(page, eventKey)).toContainText(/waiting/i);
    await expect(logRow(page, otherEventKey)).toBeVisible();
  });

  test("table has the expected columns", async ({ page }) => {
    const table = logsRegion(page).getByRole("table");
    for (const name of ["Status", "Event key", "Source", "Type", "Time"]) {
      await expect(
        table.getByRole("columnheader", { name, exact: true })
      ).toBeVisible();
    }
  });

  test("search narrows the list to the matching event and clears", async ({
    page,
  }) => {
    const search = page.getByLabel("Search");
    await expect(search).toHaveAttribute("placeholder", "Search events");

    await fillUntil(search, eventKey, async () => {
      await expect(logRow(page, otherEventKey)).toHaveCount(0, {
        timeout: 2000,
      });
    });
    await expect(logRow(page, eventKey)).toBeVisible();

    await search.clear();
    await expect(logRow(page, otherEventKey)).toBeVisible();
  });

  test("clicking a row expands its event detail and close hides it", async ({
    page,
  }) => {
    const detail = page.getByRole("button", { name: "Close" });
    await clickUntilVisible(logRow(page, eventKey), detail);
    await expect(
      page.getByRole("paragraph").filter({ hasText: eventKey })
    ).toBeVisible();

    await detail.click();

    await expect(detail).toBeHidden();
  });
});
