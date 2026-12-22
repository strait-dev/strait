import { expect, test } from "../../fixtures";

test("renames the project, and the menu shows the new name", async ({
  api,
  page,
}) => {
  await page.goto(`/app/projects/${api.getProjectId()}/settings`, {
    waitUntil: "domcontentloaded",
  });
  const name = page.getByLabel("Name");
  const save = page.getByRole("button", { name: "Save name" });
  await expect(name).toBeEnabled();
  const before = await name.inputValue();
  const renamed = `${before} renamed`;

  await expect(save).toBeDisabled();
  await name.fill(renamed);
  await save.click();
  await expect(page.getByRole("button", { name: renamed })).toBeVisible();

  await name.fill(before);
  await save.click();
  await expect(
    page.getByRole("button", { name: before, exact: true })
  ).toBeVisible();
});
