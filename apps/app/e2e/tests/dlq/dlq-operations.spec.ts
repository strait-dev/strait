import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { checkUntilChecked } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("DLQ Operations", () => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);

  test.afterEach(async () => {
    await data.cleanup.run();
  });

  const dlqRegion = (page: Page) =>
    page.getByRole("region", { name: "Dead letters" });
  const dlqRow = (page: Page, runId: string) =>
    dlqRegion(page)
      .getByRole("row")
      .filter({
        has: page.getByRole("button", { name: `View run ${runId}` }),
      });

  async function openDlq(page: Page) {
    await page.goto("/app/dlq", { waitUntil: "domcontentloaded" });
    await expect(dlqRegion(page).getByRole("table")).toBeVisible();
  }

  test("replay all asks before it replays every dead letter", async ({
    page,
  }) => {
    await data.deadLetterRun("dlq-ops-all");
    await openDlq(page);

    const replayAll = page.getByRole("button", {
      name: /^Replay all \(\d+\)$/,
    });
    await expect(replayAll).toBeVisible();
    await replayAll.click();

    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText(/Replay \d+ dead letters?\?/);
    await dialog.getByRole("button", { name: "Cancel" }).click();
    await expect(dialog).toBeHidden();
  });

  test("selecting a run offers replay and purge for the selection", async ({
    page,
  }) => {
    const { run } = await data.deadLetterRun("dlq-ops-select");
    await openDlq(page);

    await checkUntilChecked(
      dlqRow(page, run.id).getByRole("checkbox", { name: "Select row" })
    );

    await expect(
      page.getByRole("button", { name: "Replay selected (1)" })
    ).toBeVisible();
    await expect(
      page.getByRole("button", { name: "Purge selected (1)" })
    ).toBeVisible();
  });

  test("purging the selected run removes it from the queue", async ({
    page,
  }) => {
    const { run } = await data.deadLetterRun("dlq-ops-purge");
    await openDlq(page);

    await checkUntilChecked(
      dlqRow(page, run.id).getByRole("checkbox", { name: "Select row" })
    );
    await page.getByRole("button", { name: "Purge selected (1)" }).click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText("Purge 1 dead letter?");
    await dialog.getByRole("button", { name: "Purge" }).click();

    await expect(dlqRow(page, run.id)).toHaveCount(0);
    await expect(async () => {
      const entries = await api.listDlqEntries({ limit: 100 });
      expect(entries.data.map((entry) => entry.id)).not.toContain(run.id);
    }).toPass({ timeout: 10_000 });
  });
});
