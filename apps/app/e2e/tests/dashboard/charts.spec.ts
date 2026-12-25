import { expect, test } from "../../fixtures";

test.describe("Dashboard Charts", () => {
  test("the runs of the last 24 hours have a chart and a table", async ({
    page,
  }) => {
    await page.goto("/app/dashboard");
    const chart = page.getByRole("region", { name: "Runs over time" });
    await expect(chart).toBeVisible();
    await expect(chart.getByRole("link", { name: /^Failed/ })).toBeVisible();
    await expect(chart.getByRole("link", { name: /^Completed/ })).toBeVisible();
  });

  test("dashboard charts render without Recharts zero-size warnings", async ({
    page,
  }) => {
    const rechartsWarnings: string[] = [];
    page.on("console", (message) => {
      const text = message.text();
      if (
        text.includes(
          "The width(0) and height(0) of chart should be greater"
        ) ||
        text.includes("The width(-1) and height(-1) of chart should be greater")
      ) {
        rechartsWarnings.push(text);
      }
    });

    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });
    await expect(
      page.getByRole("region", { name: "Runs over time" })
    ).toBeVisible();

    expect(rechartsWarnings).toEqual([]);
  });
});
