import { ApiHelper, expect, test } from "../../fixtures";

const RESERVE = /reserve-stock/;
const CHARGE = /charge-card/;

test("a workflow run shows its steps in the order they ran, and the saved result of one", async ({
  page,
}) => {
  const { id: run } = await new ApiHelper().insertWorkflowRun({
    state: "completed",
    seconds: 100,
    steps: [
      { name: "charge-card", from: 40, to: 90, result: { charge: "ch_1" } },
      { name: "reserve-stock", from: 0, to: 40 },
    ],
  });

  await page.goto(`/app/runs/${run}`, { waitUntil: "domcontentloaded" });

  const steps = page.getByRole("region", { name: "Timeline" });
  const selected = page.getByRole("region", { name: "Selected step" });
  await expect(steps.getByRole("listitem")).toHaveText([RESERVE, CHARGE]);
  await expect(steps.getByRole("listitem").nth(0)).toContainText("40.0s");
  await expect(steps.getByRole("listitem").nth(1)).toContainText("50.0s");

  await steps.getByRole("button", { name: CHARGE }).click();
  await expect(selected.getByText("Saved result")).toBeVisible();
  await expect(selected.getByText("ch_1")).toBeVisible();

  // With a mouse, because the graph library turns the pointer off for a node that it does not let a person move.
  const inGraph = page
    .getByRole("region", { name: "Graph of the run" })
    .getByRole("button", { name: RESERVE });
  await inGraph.click();
  await expect(inGraph).toHaveAttribute("aria-pressed", "true");
});
