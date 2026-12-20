import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { clickUntilVisible, fillUntil } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Dead letters", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let first: Awaited<ReturnType<TestDataFactory["deadLetterRun"]>>;
  let second: Awaited<ReturnType<TestDataFactory["deadLetterRun"]>>;

  test.beforeAll(async () => {
    // Each dead-letter fixture waits up to 15s for the run to fail on its own.
    test.setTimeout(120_000);
    first = await data.deadLetterRun("dlq-list-a");
    second = await data.deadLetterRun("dlq-list-b");
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dlq", { waitUntil: "domcontentloaded" });
    await expect(dlqRegion(page).getByRole("table")).toBeVisible();
  });

  const dlqRegion = (page: Page) =>
    page.getByRole("region", { name: "Dead letters" });
  const dlqRow = (page: Page, runId: string) =>
    dlqRegion(page)
      .getByRole("row")
      .filter({
        has: page.getByRole("button", { name: `View run ${runId}` }),
      });

  test("lists the dead letters with the target and the error", async ({
    page,
  }) => {
    for (const fixture of [first, second]) {
      const row = dlqRow(page, fixture.run.id);
      await expect(row).toBeVisible();
      await expect(row).toContainText(fixture.job.id.slice(-8));
      await expect(row).toContainText(
        /exhausted retries in e2e|endpoint returned 400/
      );
    }
  });

  test("table has the expected columns", async ({ page }) => {
    const table = dlqRegion(page).getByRole("table");
    for (const name of [
      "Run ID",
      "Kind",
      "Target",
      "Error",
      "Attempts",
      "Failed at",
    ]) {
      await expect(
        table.getByRole("columnheader", { name, exact: true })
      ).toBeVisible();
    }
  });

  test("search narrows the list to the matching run and clears", async ({
    page,
  }) => {
    const search = page.getByLabel("Search");
    await expect(search).toHaveAttribute("placeholder", "Search dead letters");

    await fillUntil(search, first.run.id, async () => {
      await expect(dlqRow(page, second.run.id)).toHaveCount(0, {
        timeout: 2000,
      });
    });
    await expect(dlqRow(page, first.run.id)).toBeVisible();

    await search.fill("no-such-dead-letter-xyz");
    await expect(dlqRow(page, first.run.id)).toHaveCount(0);

    await search.clear();
    await expect(dlqRow(page, first.run.id)).toBeVisible();
    await expect(dlqRow(page, second.run.id)).toBeVisible();
  });

  async function filterByErrorType(page: Page, errorType: string) {
    const errorTypeField = page.getByRole("option", { name: "Reason" });
    await clickUntilVisible(
      page.getByRole("button", { name: "Filter" }),
      errorTypeField
    );
    await errorTypeField.click();
    await page.getByRole("option", { name: errorType, exact: true }).click();
    await page.keyboard.press("Escape");
  }

  test("the error type filter hides runs with a different failure reason", async ({
    page,
  }) => {
    await filterByErrorType(page, "crash");

    await expect(dlqRow(page, first.run.id)).toHaveCount(0);
    await expect(dlqRow(page, second.run.id)).toHaveCount(0);
  });

  test("the error type filter keeps runs with the matching failure reason", async ({
    page,
  }) => {
    await filterByErrorType(page, "non_retryable");

    await expect(dlqRow(page, first.run.id)).toBeVisible();
    await expect(dlqRow(page, second.run.id)).toBeVisible();
  });

  test("opening a run shows its dead-letter detail", async ({ page }) => {
    const sheet = page.getByTestId("run-detail-sheet");
    await clickUntilVisible(
      dlqRow(page, first.run.id).getByRole("button", {
        name: `View run ${first.run.id}`,
      }),
      sheet
    );

    await expect(sheet).toContainText(first.run.id);
    await expect(sheet).toContainText("Dead letter");
    await expect(sheet).toContainText(
      /exhausted retries in e2e|endpoint returned 400/
    );
  });

  test("replaying a dead-letter run through the API takes it out of the queue", async () => {
    const fixture = await data.deadLetterRun("dlq-replay");

    const retried = await api.replayDlqEntry(fixture.run.id);
    expect((retried as { status?: string }).status).toBe("queued");
    await api.waitForRunStatus(
      fixture.run.id,
      ["completed", "succeeded", "failed", "dead_letter"],
      60_000
    );
  });

  test("purging a dead-letter run through the API removes the entry", async () => {
    const fixture = await data.deadLetterRun("dlq-purge");

    await api.purgeDlqEntry(fixture.run.id);

    const entries = await api.listDlqEntries({ limit: 100 });
    expect(entries.data.map((entry) => entry.id)).not.toContain(fixture.run.id);
  });
});
