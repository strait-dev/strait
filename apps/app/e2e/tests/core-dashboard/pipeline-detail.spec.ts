import { ApiHelper, expect, test } from "../../fixtures";
import { gotoAndExpect, selectTab } from "../../support/navigation";
import { TestDataFactory } from "../../support/test-data";

test.describe("Pipeline detail dashboard", () => {
  test.describe.configure({ timeout: 150_000 });
  test.setTimeout(150_000);

  let api: ApiHelper;
  let data: TestDataFactory;

  test.beforeEach(() => {
    api = new ApiHelper();
    data = new TestDataFactory(api);
  });

  test.afterEach(async () => {
    await data?.cleanup.run();
  });

  test("renders pipeline runs, steps, settings, and pause state", async ({
    page,
  }) => {
    const job = await data.job("pipeline-detail-step");
    const pipeline = await api.createPipeline({
      name: data.name("pipeline-detail"),
      description: "E2E pipeline detail coverage",
      steps: [
        {
          job_id: job.id,
          step_ref: "fetch-record",
          depends_on: [],
        },
      ],
    });
    data.cleanup.add(() => api.deletePipeline(pipeline.id));

    const pipelineRun = await api.triggerPipeline(pipeline.id, {
      source: "pipeline-detail-e2e",
    });
    const observedRun = await api.waitForPipelineRunStatus(
      pipelineRun.id,
      ["running", "completed", "failed"],
      30_000
    );

    await gotoAndExpect(
      page,
      `/app/pipelines/${pipeline.id}`,
      page.getByRole("heading", { name: pipeline.name })
    );

    await expect(page.getByText("Total runs")).toBeVisible();
    await expect(
      page.getByText(observedRun.id.slice(-8), { exact: true })
    ).toBeVisible();
    await expect(
      page.getByText(/running|completed|failed/i).first()
    ).toBeVisible();

    const steps = page.getByRole("region", { name: "Steps" });
    await expect(steps.getByText("fetch-record").first()).toBeVisible();
    await expect(steps.getByText("Job").first()).toBeVisible();

    await selectTab(page, "Recent runs");
    await expect(
      page.getByRole("tabpanel", { name: "Recent runs" }).getByRole("table")
    ).toBeVisible();
    await expect(
      page.getByRole("row", {
        name: new RegExp(
          `${observedRun.id.slice(-8)}.*\\s(running|completed|failed)\\s`,
          "i"
        ),
      })
    ).toBeVisible();

    await selectTab(page, "Settings");
    await expect(page.getByText("Version policy")).toBeVisible();
    await expect(page.getByText("No schedule starts it.")).toBeVisible();

    await page.getByRole("button", { name: "Pause" }).click();
    await expect(page.getByRole("button", { name: "Resume" })).toBeVisible();
    await expect
      .poll(async () => (await api.getPipeline(pipeline.id)).enabled)
      .toBe(false);

    await page.getByRole("button", { name: "Resume" }).click();
    await expect(page.getByRole("button", { name: "Pause" })).toBeVisible();
    await expect
      .poll(async () => (await api.getPipeline(pipeline.id)).enabled)
      .toBe(true);
  });

  test("surfaces failed pipeline runs from a real failed step", async ({
    page,
  }) => {
    const failingJob = await data.job("pipeline-detail-failure", {
      endpoint_url: api.fakeEndpoint("/fail"),
      max_attempts: 1,
      timeout_secs: 5,
    });
    const pipeline = await api.createPipeline({
      name: data.name("pipeline-detail-failure"),
      steps: [
        {
          job_id: failingJob.id,
          step_ref: "failing-step",
          depends_on: [],
        },
      ],
    });
    data.cleanup.add(() => api.deletePipeline(pipeline.id));

    const pipelineRun = await api.triggerPipeline(pipeline.id, {
      source: "pipeline-detail-failure-e2e",
    });
    const failedRun = await api.waitForPipelineRunStatus(
      pipelineRun.id,
      ["failed"],
      90_000
    );

    await gotoAndExpect(
      page,
      `/app/pipelines/${pipeline.id}`,
      page.getByRole("heading", { name: pipeline.name })
    );

    await expect(
      page.getByText(failedRun.id.slice(-8), { exact: true })
    ).toBeVisible();
    await selectTab(page, "Recent runs");
    await expect(
      page.getByRole("row", {
        name: new RegExp(`${failedRun.id.slice(-8)}.*\\sfailed\\s`, "i"),
      })
    ).toBeVisible();
  });
});
