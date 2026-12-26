import { describe, expect, it } from "vitest";
import type { RunGraph } from "@/hooks/api/types";
import {
  errorText,
  focusOf,
  type GraphModel,
  jobGraph,
  pipelineGraph,
  RESULT_ID,
  TRIGGER_ID,
  workflowGraph,
} from "../model";
import { headlineOf } from "../words";
import { at, run, step, workflow } from "./data";

const edges = (model: GraphModel) =>
  model.edges
    .map(({ source, target }) => `${source}>${target}`)
    .map((edge) => edge.replace(TRIGGER_ID, "start").replace(RESULT_ID, "end"))
    .sort();
const during = (from: number, to: number) => ({
  started_at: at(from),
  finished_at: at(to),
});
const headline = (shown: ReturnType<typeof run>, model: GraphModel) =>
  headlineOf(shown, model, focusOf(shown, model));

describe("workflowGraph", () => {
  const flow = (fields = {}) => run({ kind: "workflow", ...fields });

  it("draws steps that followed each other as a line, without the pairs that the line proves", () => {
    const model = workflowGraph(flow(), [
      step("c", during(5, 6)),
      step("a", during(0, 2)),
      step("b", during(2, 5)),
    ]);

    expect(edges(model)).toEqual(["a>b", "b>c", "c>end", "start>a"]);
  });

  it("draws steps whose times overlap side by side", () => {
    const model = workflowGraph(flow(), [
      step("a", during(0, 1)),
      step("b", during(2, 6)),
      step("c", during(3, 5)),
      step("d", during(7, 8)),
    ]);

    expect(edges(model)).toEqual([
      "a>b",
      "a>c",
      "b>d",
      "c>d",
      "d>end",
      "start>a",
    ]);
  });

  it("joins the branches in the step that waited for them, also inside a branch", () => {
    const inBranch = (branch: string, fields = {}) => ({
      workflow: workflow({ branch, ...fields }),
    });
    const model = workflowGraph(flow(), [
      step("ship", {
        started_at: at(1),
        finished_at: undefined,
        workflow: workflow({ kind: "all", counter: 3 }),
      }),
      step("us", { ...during(1, 2), ...inBranch("ship:3:0") }),
      step("fast", {
        started_at: at(1),
        finished_at: undefined,
        ...inBranch("ship:3:1", { kind: "race" }),
      }),
      step("air", { ...during(1, 4), ...inBranch("ship:3:1/fast:0:a%2Fb") }),
      step("after", during(5, 6)),
    ]);

    expect(edges(model)).toEqual([
      "after>end",
      "air>fast",
      "fast>ship",
      "ship>after",
      "start>air",
      "start>us",
      "us>ship",
    ]);
    expect(model.nodes.find(({ id }) => id === "air")?.branch).toBe("a/b");
  });

  it("claims nothing after a step that is open", () => {
    const shown = flow({ status: "waiting", finished_at: undefined });
    const model = workflowGraph(shown, [
      step("a", during(0, 2)),
      step("nap", {
        status: "waiting",
        started_at: at(3),
        finished_at: undefined,
        workflow: workflow({ kind: "sleep" }),
      }),
    ]);

    expect(edges(model)).toEqual(["a>nap", "start>a"]);
    expect(headline(shown, model)).toBe("Waiting at nap");
  });

  it("shows the code between the steps of a run that goes on", () => {
    const shown = flow({ status: "running", finished_at: undefined });
    const model = workflowGraph(shown, [step("a", during(0, 2))]);

    expect(focusOf(shown, model)?.kind).toBe("between_steps");
  });

  it("opens on the step of the branch that failed, and not on the step that waited for it", () => {
    const shown = flow({ status: "failed", error: "declined" });
    const model = workflowGraph(shown, [
      step("charge", {
        ...during(0, 4),
        status: "failed",
        attempt: 3,
        workflow: workflow({
          branch: "ship:0:us",
          error: { type: "card.declined", message: "No funds" },
        }),
      }),
      step("ship", {
        ...during(0, 5),
        status: "failed",
        workflow: workflow({ kind: "all" }),
      }),
    ]);

    expect(focusOf(shown, model)?.error).toBe("card.declined: No funds");
    expect(headline(shown, model)).toBe("Failed at charge after 3 tries");
  });

  it("stops the open steps of a run that ended", () => {
    const shown = flow({ status: "timed_out" });
    const model = workflowGraph(shown, [
      step("approve", {
        status: "waiting",
        finished_at: undefined,
        workflow: workflow({ kind: "wait_for_event" }),
      }),
    ]);

    expect(focusOf(shown, model)).toMatchObject({
      status: "timed_out",
      ended: true,
      finished_at: at(10),
    });
    expect(headline(shown, model)).toBe("Timed out at approve");
  });

  it("puts an error that no step has on the result", () => {
    const shown = flow({ status: "failed", error: "boom" });
    const model = workflowGraph(shown, [step("a", during(0, 2))]);

    expect(focusOf(shown, model)).toMatchObject({
      id: RESULT_ID,
      error: "boom",
    });
  });
});

describe("pipelineGraph", () => {
  const graph = {
    nodes: [
      { step_ref: "a", type: "job", status: "failed", attempt: 1 },
      {
        step_ref: "b",
        type: "job",
        status: "canceled",
        attempt: 0,
        depends_on: ["a", "gone"],
      },
    ],
  } as unknown as RunGraph;

  it("joins the version that ran with its steps, and tells the steps it did not reach", () => {
    const shown = run({ kind: "pipeline", status: "failed" });
    const model = pipelineGraph(shown, graph, [
      step("a", { id: "s1", status: "failed", workflow: undefined }),
    ]);

    expect(edges(model)).toEqual(["b>end", "s1>b", "start>s1"]);
    expect(model.nodes.map(({ reached }) => reached)).toEqual([
      true,
      true,
      false,
      true,
    ]);
    expect(headline(shown, model)).toBe("Failed at a");
  });

  it("does not take a step that waits for the steps before it for one that has begun", () => {
    const shown = run({
      kind: "pipeline",
      status: "running",
      finished_at: undefined,
    });
    const model = pipelineGraph(shown, graph, [
      step("a", { status: "running", finished_at: undefined }),
      step("b", {
        status: "waiting",
        started_at: undefined,
        finished_at: undefined,
        workflow: undefined,
        pipeline: {
          deps_completed: 0,
          deps_required: 1,
          job_run_id: null,
          pipeline_step_id: "x",
        },
      }),
    ]);

    expect(model.nodes[2]).toMatchObject({ status: "pending", reached: false });
  });
});

describe("jobGraph", () => {
  const labels = (model: GraphModel) => model.nodes.map(({ label }) => label);

  it("shows the attempts before the last one as one node", () => {
    const shown = run({
      status: "dead_letter",
      attempt: 3,
      max_attempts: 3,
      retrying_since: at(1),
      started_at: at(8),
      error: "500",
    });
    const model = jobGraph(shown);

    expect(labels(model)).toEqual([
      "Triggered",
      "Queued",
      "Attempts 1 to 2",
      "Attempt 3",
      "Result",
    ]);
    expect(headline(shown, model)).toBe("Failed, attempt 3 of 3");
  });

  it("shows when a run that failed goes on", () => {
    const shown = run({
      status: "queued",
      attempt: 2,
      max_attempts: 3,
      retrying_since: at(1),
      started_at: undefined,
      finished_at: undefined,
      next_retry_at: at(60),
    });
    const model = jobGraph(shown);

    expect(focusOf(shown, model)).toMatchObject({
      status: "retrying",
      nextTryAt: at(60),
    });
    expect(headline(shown, model)).toBe("Waiting to retry, attempt 2 of 3");
  });

  it("opens on the queue while nothing has started", () => {
    const shown = run({
      status: "queued",
      attempt: 1,
      started_at: undefined,
      finished_at: undefined,
    });

    expect(headline(shown, jobGraph(shown))).toBe("Queued");
  });
});

it("reads the message of an error of any shape", () => {
  expect(errorText({ type: "a", message: "b" })).toBe("a: b");
  expect(errorText("plain")).toBe("plain");
  expect(errorText({ code: 1 })).toContain('"code": 1');
  expect(errorText(null)).toBeUndefined();
});
