import { expect, test } from "../../fixtures";

test.describe("Project settings", () => {
  test("the settings page for the active project renders its card", async ({
    api,
    page,
  }) => {
    await page.goto(`/app/projects/${api.getProjectId()}/settings`, {
      waitUntil: "domcontentloaded",
    });

    await expect(page).toHaveURL(/\/app\/projects\/.+\/settings$/);
    const main = page.getByRole("main");
    await expect(main).toContainText("Project settings");
    await expect(main).toContainText(
      "No configurable project settings are available at launch."
    );
  });
});
