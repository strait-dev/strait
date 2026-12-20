import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { TestDataFactory } from "../../support/test-data";

const LIVE_PATH = "/api/live";

const runRow = (page: Page, runId: string) =>
  page
    .getByRole("region", { name: "Runs" })
    .getByRole("row")
    .filter({ has: page.locator(`a[href$="/app/runs/${runId}"]`) });

test.describe("Live updates", () => {
  test.setTimeout(120_000);

  test("E2E-035 an open page shows a new run and its end without a reload", async ({
    page,
  }) => {
    const api = new ApiHelper();
    const data = new TestDataFactory(api);
    const job = await data.job("live-updates");

    try {
      const stream = page.waitForResponse((response) =>
        response.url().endsWith(LIVE_PATH)
      );
      await page.goto("/app/runs", { waitUntil: "domcontentloaded" });
      expect((await stream).status()).toBe(200);

      const run = await api.triggerJob(job.id, { expected: "success" });
      // The slow fallback asks once a minute, so only the stream is this fast.
      const row = runRow(page, run.id);
      await expect(row).toBeVisible({ timeout: 10_000 });
      await api.waitForRunStatus(run.id, ["completed"]);
      await expect(row.getByText(/completed/i)).toBeVisible({
        timeout: 10_000,
      });
    } finally {
      await data.cleanup.run();
    }
  });

  test("EVT-210 an open page reads again after the stream was down", async ({
    page,
  }) => {
    const api = new ApiHelper();
    const data = new TestDataFactory(api);
    const job = await data.job("live-reconnect");

    try {
      await page.route(`**${LIVE_PATH}`, (route) => route.abort());
      await page.goto("/app/runs", { waitUntil: "domcontentloaded" });
      const run = await api.triggerJob(job.id, { expected: "success" });

      await page.unroute(`**${LIVE_PATH}`);

      await expect(runRow(page, run.id)).toBeVisible({ timeout: 30_000 });
    } finally {
      await data.cleanup.run();
    }
  });
});
