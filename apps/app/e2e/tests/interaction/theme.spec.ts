import { expect, test } from "../../fixtures";

test.describe("Theme", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });
  });

  test("the page carries a light or dark color scheme class", async ({
    page,
  }) => {
    await expect(page.locator("html")).toHaveClass(/\b(light|dark)\b/);
  });

  test("the theme toggle switches the color scheme", async ({ page }) => {
    const html = page.locator("html");
    const toggle = page.getByRole("button", { name: "Toggle theme" });
    await expect(toggle).toBeVisible();
    const before = (await html.getAttribute("class"))?.includes("dark")
      ? "dark"
      : "light";
    const after = before === "dark" ? "light" : "dark";

    await expect(async () => {
      await toggle.click({ timeout: 2000 });
      await expect(html).toHaveClass(new RegExp(`\\b${after}\\b`), {
        timeout: 2000,
      });
    }).toPass({ timeout: 30_000 });
    await expect(html).not.toHaveClass(new RegExp(`\\b${before}\\b`));
  });
});
