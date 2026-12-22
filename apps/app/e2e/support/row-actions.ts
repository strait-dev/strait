import { expect, type Locator } from "@playwright/test";

const trigger = (row: Locator) =>
  row.getByRole("button", { name: "Row actions" });

/** Runs an action of a table row from the menu at its end. */
export async function chooseRowAction(row: Locator, name: string) {
  const action = row.page().getByRole("menuitem", { name });
  // The menu does not open before the page has its code.
  await expect(async () => {
    if (!(await action.isVisible())) {
      await trigger(row).click();
    }
    await expect(action).toBeVisible({ timeout: 1000 });
  }).toPass({ timeout: 15_000 });
  await action.click();
}

/** Expects a row to show none of the actions. A row without any action has no menu. */
export async function expectNoRowAction(row: Locator, names: string[]) {
  await expect(row).toBeVisible();
  if ((await trigger(row).count()) === 0) {
    return;
  }
  const items = row.page().getByRole("menuitem");
  await expect(async () => {
    if (!(await items.first().isVisible())) {
      await trigger(row).click();
    }
    await expect(items.first()).toBeVisible({ timeout: 1000 });
  }).toPass({ timeout: 15_000 });
  for (const name of names) {
    await expect(items.filter({ hasText: name })).toHaveCount(0);
  }
  await row.page().keyboard.press("Escape");
}
