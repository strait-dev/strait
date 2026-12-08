import type { Page } from "@playwright/test";
import { expect, test } from "../../fixtures";
import { clickUntilVisible } from "../../support/navigation";

const ACTIVE_PROJECT = "Default project";

test.describe("Project switching", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/app/dashboard", { waitUntil: "domcontentloaded" });
  });

  const switcher = (page: Page) =>
    page.getByRole("button", { name: ACTIVE_PROJECT }).first();

  test("the sidebar shows the active project in the switcher", async ({
    page,
  }) => {
    await expect(switcher(page)).toBeVisible();
    await expect(switcher(page)).toBeEnabled();
  });

  test("opening the switcher lists the active project as the checked one", async ({
    page,
  }) => {
    const option = page.getByRole("menuitemcheckbox", {
      name: ACTIVE_PROJECT,
    });
    await expect(switcher(page)).toBeEnabled();
    await clickUntilVisible(switcher(page), option);

    await expect(option).toBeChecked();
  });

  test("the switcher offers to create a project", async ({ page }) => {
    const newProject = page.getByRole("menuitem", { name: "New project" });
    await expect(switcher(page)).toBeEnabled();
    await clickUntilVisible(switcher(page), newProject);

    await newProject.click();

    await expect(
      page
        .getByRole("dialog")
        .getByRole("heading", { name: "Create new project" })
    ).toBeVisible();
  });
});
