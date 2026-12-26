import type { Page } from "@playwright/test";
import { expect, test } from "../../fixtures";

/** The number under a label. */
const numberUnder = (page: Page, label: string) =>
  page
    .getByRole("term")
    .filter({ hasText: label })
    .locator("xpath=following-sibling::dd[1]");

test.describe("Dashboard Metrics", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard");
  });

  for (const label of ["Failed runs", "Finished runs"]) {
    test(`${label} shows a number`, async ({ page }) => {
      await expect(numberUnder(page, label)).toHaveText(/^[\d,]+$/);
    });
  }

  test("p95 duration shows a duration or says that it is not known", async ({
    page,
  }) => {
    await expect(numberUnder(page, "p95 duration")).toHaveText(/\d|n\/a/);
  });

  test("success rate is a formatted percentage, or says that nothing ran", async ({
    page,
  }) => {
    await expect(numberUnder(page, "Success rate")).toHaveText(
      /^(\d{1,2}\.\d%|100%|No runs)$/
    );
  });
});
