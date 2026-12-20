import { ApiHelper, expect, test } from "../../fixtures";

let pipelineName: string;
let api: ApiHelper;
let pipelineId: string;
let rootJobId: string;
let childJobId: string;

test.describe("Pipelines", () => {
  test.beforeAll(async () => {
    api = new ApiHelper();
    // The hook runs again in a worker that takes a second test of the file, so each run needs names of its own.
    const runId = crypto.randomUUID().slice(0, 8);
    pipelineName = `e2e-core-pipeline-${runId}`;
    const rootJobName = `e2e-wf-root-${runId}`;
    const childJobName = `e2e-wf-child-${runId}`;
    const rootJob = await api.createJob({
      name: rootJobName,
      endpoint_url: api.fakeEndpoint("/success"),
    });
    const childJob = await api.createJob({
      name: childJobName,
      endpoint_url: api.fakeEndpoint("/success"),
    });
    rootJobId = rootJob.id;
    childJobId = childJob.id;

    const pipeline = await api.createPipeline({
      name: pipelineName,
      description: "Pipeline seeded by Playwright",
      steps: [
        { job_id: rootJobId, step_ref: "root" },
        { job_id: childJobId, step_ref: "child", depends_on: ["root"] },
      ],
    });
    pipelineId = pipeline.id;
  });

  test.afterAll(async () => {
    await Promise.allSettled([
      pipelineId ? api.deletePipeline(pipelineId) : Promise.resolve(),
      rootJobId ? api.deleteJob(rootJobId) : Promise.resolve(),
      childJobId ? api.deleteJob(childJobId) : Promise.resolve(),
    ]);
  });

  test.beforeEach(async ({ page }) => {
    await page.goto("/app/pipelines", { waitUntil: "domcontentloaded" });
    await expect(page.getByRole("region", { name: "Pipelines" })).toBeVisible();
  });

  test("renders controls and the seeded pipeline", async ({ page }) => {
    await expect(page).toHaveURL(/\/app\/pipelines/);
    await expect(page.getByPlaceholder("Search pipelines")).toBeVisible();
    await expect(page.getByRole("button", { name: "Filter" })).toBeVisible();
    await expect(page.getByText(pipelineName)).toBeVisible();
  });

  test("accepts search input without losing the seeded pipeline", async ({
    page,
  }) => {
    await page.getByPlaceholder("Search pipelines").fill(pipelineName);

    await expect(page.getByPlaceholder("Search pipelines")).toHaveValue(
      pipelineName
    );
    await expect(page.getByText(pipelineName)).toBeVisible();
  });
});
