import { ApiHelper, expect, test } from "../../fixtures";
import { TestDataFactory } from "../../support/test-data";

test("promotes a deployment, and rolls back to the one before it", async ({
  page,
}) => {
  const api = new ApiHelper();
  const data = new TestDataFactory(api);
  const [older, newer] = [data.name("older"), data.name("newer")];
  await api.createDeployment(older);
  await api.createDeployment(newer);
  await page.goto("/app/deployments", { waitUntil: "domcontentloaded" });
  const row = (name: string) => page.getByRole("row", { name });
  const confirm = page.getByRole("alertdialog");

  await row(newer).getByRole("button", { name: "Promote" }).click();
  await confirm.getByRole("button", { name: "Promote" }).click();
  await expect(row(newer).getByText("Active", { exact: true })).toBeVisible();

  await row(older).getByRole("button", { name: "Roll back" }).click();
  await confirm.getByRole("button", { name: "Roll back" }).click();
  await expect(row(older).getByText("Active", { exact: true })).toBeVisible();
  await expect(
    row(newer).getByRole("button", { name: "Promote" })
  ).toBeVisible();
});
