import { describe, expect, it } from "vitest";
import { foldFinished, isFold } from "../fold";
import { workflowGraph } from "../model";
import { at, run, step } from "./data";

const line = (count: number) =>
  workflowGraph(
    run({ kind: "workflow", status: "failed" }),
    Array.from({ length: count }, (_, index) =>
      step(`s${index}`, {
        started_at: at(index),
        finished_at: at(index + 1),
        status: index === count - 1 ? "failed" : "completed",
      })
    )
  );
const names = (model: ReturnType<typeof line>) =>
  model.nodes.map(({ label }) => label);

describe("foldFinished", () => {
  it("draws a long line of finished steps as one node and keeps the line whole", () => {
    const folded = foldFinished(line(100), undefined);

    expect(names(folded)).toEqual([
      "Triggered",
      "s0",
      "s1",
      "95 finished steps",
      "s97",
      "s98",
      "s99",
      "Result",
    ]);
    const fold = folded.nodes.find(({ id }) => isFold(id));
    expect(folded.edges).toContainEqual(
      expect.objectContaining({ source: "s1", target: fold?.id })
    );
    expect(folded.edges).toContainEqual(
      expect.objectContaining({ source: fold?.id, target: "s97" })
    );
    expect(folded.edges).toHaveLength(folded.nodes.length - 1);
  });

  it("keeps the step that a person picked", () => {
    expect(names(foldFinished(line(100), "s50"))).toContain("s50");
  });

  it("leaves a short run as it is", () => {
    const model = line(8);
    expect(foldFinished(model, undefined)).toBe(model);
  });
});
