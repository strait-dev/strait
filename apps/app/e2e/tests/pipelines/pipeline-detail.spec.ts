import { ApiHelper, expect, test } from "../../fixtures";

let pipelineName: string;
let api: ApiHelper;
let pipelineId: string;
let rootJobId: string;
let childJobId: string;

test.describe("Pipeline Detail Page", () => {
  test.beforeAll(async () => {
    api = new ApiHelper();
    // The hook runs again in a worker that takes a second test of the file, so each run needs names of its own.
    const runId = crypto.randomUUID().slice(0, 8);
    pipelineName = `e2e-core-pipeline-detail-${runId}`;
    const rootJobName = `e2e-wf-detail-root-${runId}`;
    const childJobName = `e2e-wf-detail-child-${runId}`;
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
      description: "Pipeline detail seeded by Playwright",
      steps: [
        { job_id: rootJobId, step_ref: "root" },
        { job_id: childJobId, step_ref: "child", depends_on: ["root"] },
      ],
    });
    pipelineId = pipeline.id;
  });

  test.afterAll(async () => {
    if (pipelineId) {
      await api.deletePipeline(pipelineId).catch(() => undefined);
    }
    await Promise.allSettled([
      rootJobId ? api.deleteJob(rootJobId) : Promise.resolve(),
      childJobId ? api.deleteJob(childJobId) : Promise.resolve(),
    ]);
  });

  test("overview shows actions, metrics, and recent activity", async ({
    page,
  }) => {
    await page.goto(`/app/pipelines/${pipelineId}`, {
      waitUntil: "domcontentloaded",
    });

    await expect(
      page.getByRole("heading", { name: pipelineName })
    ).toBeVisible();
    await expect(page.getByRole("button", { name: "Trigger" })).toBeVisible();
    await expect(page.getByRole("button", { name: "Pause" })).toBeVisible();
    await expect(page.getByText("Success rate")).toBeVisible();
    await expect(page.getByText("Total runs")).toBeVisible();
    await expect(
      page.getByText("Recent activity", { exact: true })
    ).toBeVisible();
  });

  test("deletes pipelines before their referenced jobs without cleanup errors", async () => {
    const cleanupRun = Date.now();
    const cleanupRoot = await api.createJob({
      name: `e2e-wf-cleanup-root-${cleanupRun}`,
      endpoint_url: api.fakeEndpoint("/success"),
    });
    const cleanupChild = await api.createJob({
      name: `e2e-wf-cleanup-child-${cleanupRun}`,
      endpoint_url: api.fakeEndpoint("/success"),
    });
    const cleanupPipeline = await api.createPipeline({
      name: `e2e-wf-cleanup-${cleanupRun}`,
      steps: [
        { job_id: cleanupRoot.id, step_ref: "root" },
        {
          job_id: cleanupChild.id,
          step_ref: "child",
          depends_on: ["root"],
        },
      ],
    });

    await api.deletePipeline(cleanupPipeline.id);
    const rootDelete = await api.requestRaw(
      "DELETE",
      `/v2/jobs/${cleanupRoot.id}`
    );
    const childDelete = await api.requestRaw(
      "DELETE",
      `/v2/jobs/${cleanupChild.id}`
    );

    expect(rootDelete.status).toBe(204);
    expect(childDelete.status).toBe(204);
  });
});
