import { ApiHelper, expect, test } from "../../fixtures";
import { gotoAndExpect } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

let api: ApiHelper;
let data: TestDataFactory;
let eventKey: string;
let pipelineRunId: string;

test.describe("Waits dashboard", () => {
  test.describe.configure({ timeout: 120_000 });
  test.setTimeout(120_000);

  test.beforeEach(async () => {
    api = new ApiHelper();
    data = new TestDataFactory(api);

    eventKey = data.name("approval-event");
    const pipeline = await api.createPipeline({
      name: data.name("event-pipeline"),
      steps: [
        {
          step_ref: "await-approval",
          step_type: "wait_for_event",
          event_key: eventKey,
          event_timeout_secs: 300,
        },
      ],
    });
    data.cleanup.add(() => api.deletePipeline(pipeline.id));
    data.cleanup.add(() =>
      api.sendEvent(eventKey, { approved: true }).catch(() => undefined)
    );

    const pipelineRun = await api.triggerPipeline(pipeline.id, {
      case_id: eventKey,
    });
    pipelineRunId = pipelineRun.id;

    await api.waitForWait(
      (event) =>
        event.event_key === eventKey &&
        event.pipeline_run_id === pipelineRunId &&
        event.status === "waiting",
      60_000
    );
  });

  test.afterEach(async () => {
    await data?.cleanup.run();
  });

  test("filters the waits by their status", async ({ page }) => {
    await gotoAndExpect(
      page,
      "/app/waits?statuses=waiting",
      page.getByRole("region", { name: "Waits" })
    );
    await expect(page.getByText(eventKey)).toBeVisible();
    // Other tests may have waits of their own on the page.
    const row = page.getByRole("row", {
      name: new RegExp(`Waiting ${escapeRegExp(eventKey)}`),
    });
    await expect(row).toBeVisible();
    await expect(
      row.getByRole("cell", { name: "pipeline step" })
    ).toBeVisible();
    await expect(
      row.getByRole("cell", { name: "event", exact: true })
    ).toBeVisible();

    await api.sendEvent(eventKey, { approved: true });
    await api.waitForWait(
      (event) => event.event_key === eventKey && event.status === "received",
      60_000
    );

    await gotoAndExpect(
      page,
      "/app/waits?statuses=received",
      page.getByRole("region", { name: "Waits" })
    );
    await expect(page.getByText(eventKey)).toBeVisible();
    await expect(page.getByText("Received").first()).toBeVisible();

    await gotoAndExpect(
      page,
      "/app/waits?statuses=waiting",
      page.getByRole("region", { name: "Waits" })
    );
    await expect(page.getByText(eventKey)).toHaveCount(0);
  });

  test("searches waits by their key", async ({ page }) => {
    await api.sendEvent(eventKey, { approved: true });
    await api.waitForWait(
      (event) => event.event_key === eventKey && event.status === "received",
      60_000
    );

    await gotoAndExpect(
      page,
      "/app/waits",
      page.getByRole("region", { name: "Waits" })
    );

    const waitsRegion = page.getByRole("region", { name: "Waits" });
    await page.getByLabel("Search").fill(eventKey);
    await expect(waitsRegion.getByText(eventKey)).toBeVisible();
    await expect(
      waitsRegion.getByRole("row", {
        name: new RegExp(`Received ${escapeRegExp(eventKey)}`),
      })
    ).toBeVisible();
    await expect(
      waitsRegion.getByRole("cell", { name: "pipeline step" }).first()
    ).toBeVisible();
    await expect(
      waitsRegion.getByRole("cell", { name: "event", exact: true }).first()
    ).toBeVisible();
  });
});

function escapeRegExp(value: string) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}
