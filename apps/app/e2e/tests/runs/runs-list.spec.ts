import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import {
  checkUntilChecked,
  clickUntilVisible,
  fillUntil,
} from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Runs List", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  let completedRunId: string;
  let failedRunId: string;

  test.beforeAll(async () => {
    // Waiting for the failing run to end can take up to a minute.
    test.setTimeout(120_000);
    const completed = await data.successfulJobRun("runs-list-ok");
    const failed = await data.failedJobRun("runs-list-bad");
    completedRunId = completed.run.id;
    failedRunId = failed.run.id;
  });

  test.afterAll(async () => {
    await data.cleanup.run();
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/runs", { waitUntil: "domcontentloaded" });
    await expect(runsRegion(page).getByRole("table")).toBeVisible();
  });

  const runsRegion = (page: Page) => page.getByRole("region", { name: "Runs" });
  const runRow = (page: Page, runId: string) =>
    runsRegion(page)
      .getByRole("row")
      .filter({ has: page.locator(`a[href$="/app/runs/${runId}"]`) });
  const selectionBar = (page: Page, name: string) =>
    page
      .getByRole("button", { name })
      .and(page.locator("[data-slot=tooltip-trigger]"));

  test("lists the seeded runs with their status", async ({ page }) => {
    await expect(runRow(page, completedRunId)).toContainText(/completed/i);
    await expect(runRow(page, failedRunId)).toContainText(
      /failed|dead.?letter/i
    );
  });

  test("table has the expected columns", async ({ page }) => {
    const table = runsRegion(page).getByRole("table");
    for (const name of [
      "Run ID",
      "Kind",
      "Target",
      "Status",
      "Duration",
      "Attempt",
      "Trigger",
      "Started",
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
    await expect(search).toHaveAttribute("placeholder", "Search this page");

    await fillUntil(search, completedRunId, async () => {
      await expect(runRow(page, failedRunId)).toHaveCount(0, { timeout: 2000 });
    });
    await expect(runRow(page, completedRunId)).toBeVisible();

    await search.fill("no-such-run-xyz");
    await expect(runRow(page, completedRunId)).toHaveCount(0);

    await search.clear();
    await expect(runRow(page, completedRunId)).toBeVisible();
    await expect(runRow(page, failedRunId)).toBeVisible();
  });

  test("the status filter keeps only the chosen status", async ({ page }) => {
    await clickUntilVisible(
      page.getByRole("button", { name: "Filter" }),
      page.getByRole("option", { name: "Status" })
    );
    await page.getByRole("option", { name: "Status" }).click();
    await page.getByRole("option", { name: "Completed", exact: true }).click();
    await page.keyboard.press("Escape");

    await expect(runRow(page, completedRunId)).toBeVisible();
    await expect(runRow(page, failedRunId)).toHaveCount(0);
  });

  test("the status menu stays open for a second status", async ({ page }) => {
    await clickUntilVisible(
      page.getByRole("button", { name: "Filter" }),
      page.getByRole("option", { name: "Status" })
    );
    await page.getByRole("option", { name: "Status" }).click();
    await page.getByRole("option", { name: "Completed", exact: true }).click();
    await expect(runRow(page, failedRunId)).toHaveCount(0);

    await page
      .getByRole("option", { name: "Dead letter", exact: true })
      .click();
    await page.keyboard.press("Escape");
    await expect(runRow(page, completedRunId)).toBeVisible();
    await expect(runRow(page, failedRunId)).toBeVisible();
  });

  test("the kind filter keeps only the runs of that kind", async ({ page }) => {
    await page.getByRole("combobox", { name: "Kind" }).selectOption("pipeline");

    await expect(page).toHaveURL(/kind=pipeline/);
    await expect(runRow(page, completedRunId)).toHaveCount(0);

    await page.getByRole("combobox", { name: "Kind" }).selectOption("job");
    await expect(runRow(page, completedRunId)).toBeVisible();
  });

  test("selecting a run shows the view and replay actions", async ({
    page,
  }) => {
    await checkUntilChecked(
      runRow(page, completedRunId).getByRole("checkbox", {
        name: "Select row",
      })
    );

    await expect(selectionBar(page, "View")).toBeVisible();
    await expect(selectionBar(page, "Replay")).toBeVisible();
    // The run has ended, so there is nothing to cancel.
    await expect(selectionBar(page, "Cancel")).toHaveCount(0);
  });

  test("select all selects every row on the page", async ({ page }) => {
    await checkUntilChecked(
      runsRegion(page).getByRole("checkbox", { name: "Select all" })
    );

    await expect(
      runRow(page, completedRunId).getByRole("checkbox", {
        name: "Select row",
      })
    ).toBeChecked();
    await expect(
      runRow(page, failedRunId).getByRole("checkbox", { name: "Select row" })
    ).toBeChecked();
  });

  test("clicking a row opens the run detail sheet", async ({ page }) => {
    const sheet = page.getByTestId("run-detail-sheet");
    await clickUntilVisible(
      runRow(page, completedRunId).getByRole("cell", {
        name: "Job",
        exact: true,
      }),
      sheet
    );

    await expect(sheet).toContainText(completedRunId);
    await expect(sheet).toContainText(/completed/i);
  });
});
