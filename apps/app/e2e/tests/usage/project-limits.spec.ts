import { expect, test } from "../../fixtures";

const LEFT = /[\d,]+ remaining/;

// E2E-018: the server that the suite runs against sets runs_per_day.
test("shows a project's run limit and what is left of it", async ({ page }) => {
  await page.goto("/app/usage", { waitUntil: "domcontentloaded" });

  await expect(page.getByText("Runs per day")).toBeVisible();
  await expect(page.getByText(LEFT)).toBeVisible();
});
