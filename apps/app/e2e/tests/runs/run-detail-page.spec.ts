import { ApiHelper, expect, test } from "../../fixtures";
import { selectTab } from "../../support/navigation";
import {
  expectNotFoundOnLoad,
  expectNotFoundOnNavigation,
} from "../../support/not-found";
import { TestDataFactory } from "../../support/test-data";

test.describe("Run detail page", () => {
  test.describe.configure({ timeout: 120_000 });
  test.setTimeout(120_000);

  test.beforeEach(({ browserName }, testInfo) => {
    testInfo.annotations.push({ type: "browser", description: browserName });
    testInfo.setTimeout(120_000);
  });

  test("renders run metadata, payload, response, and logs", async ({
    page,
  }) => {
    const api = new ApiHelper();
    const data = new TestDataFactory(api);
    const job = await data.job("run-detail");
    const run = await api.triggerJob(job.id, { expected: "success" });

    try {
      await expect(async () => {
        const found = await api.getRun(run.id);
        expect(found.id).toBe(run.id);
      }).toPass({ timeout: 15_000 });

      await page.goto(`/app/runs/${run.id}`, {
        waitUntil: "domcontentloaded",
      });

      await expect(page.getByRole("heading", { name: run.id })).toBeVisible();
      await expect(
        page.getByText(/queued|running|completed|failed|dead letter/i).first()
      ).toBeVisible();
      await expect(
        page.getByRole("region", { name: "What happened" })
      ).toBeVisible();

      await selectTab(page, "Payload");
      await expect(
        page.getByRole("tabpanel").getByText("expected")
      ).toBeVisible();
      await selectTab(page, "Response");
      await expect(
        page.getByRole("tabpanel").locator("pre").first()
      ).toBeVisible();
      await selectTab(page, "Logs");
      await expect(page.getByText(/No log events|run/i).first()).toBeVisible();
    } finally {
      await api.cancelRun(run.id).catch(() => undefined);
      await data.cleanup.run();
    }
  });

  test("renders failed run context for dead-lettered runs", async ({
    page,
  }) => {
    const api = new ApiHelper();
    const data = new TestDataFactory(api);
    const failed = await data.failedJobRun("run-detail-failed");
    const failedRunId = failed.run.id;

    try {
      await page.goto(`/app/runs/${failedRunId}`, {
        waitUntil: "domcontentloaded",
      });

      await expect(
        page.getByRole("heading", { name: failedRunId })
      ).toBeVisible();
      await expect(page.getByText(/failed|dead letter/i).first()).toBeVisible();
      await expect(
        page.getByRole("region", { name: "What happened" })
      ).toBeVisible();
      await selectTab(page, "Payload");
      await expect(
        page.getByRole("tabpanel").getByText("expected")
      ).toBeVisible();
      await selectTab(page, "Response");
      await expect(
        page.getByRole("tabpanel").locator("pre").first()
      ).toBeVisible();
    } finally {
      await data.cleanup.run();
    }
  });

  test("REST-264 shows not-found state for invalid run IDs", async ({
    page,
  }) => {
    await expectNotFoundOnLoad(
      page,
      "/app/runs/not-a-real-run",
      "Run not found"
    );
  });

  test("REST-264 shows not-found state on a client navigation", async ({
    page,
  }) => {
    await expectNotFoundOnNavigation(page, {
      from: "/app/runs",
      path: "/app/runs/not-a-real-run",
      title: "Run not found",
    });
  });
});
