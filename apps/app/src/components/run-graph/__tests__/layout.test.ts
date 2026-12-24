import { describe, expect, it } from "vitest";
import { type Box, layoutGraph, routePath, viewOf } from "../layout";

const node = (id: string) => ({ id, width: 100, height: 40 });
const edge = (source: string, target: string) => ({
  id: `${source}>${target}`,
  source,
  target,
});
const overlap = (a: Box, b: Box) =>
  a.x < b.x + b.width &&
  b.x < a.x + a.width &&
  a.y < b.y + b.height &&
  b.y < a.y + a.height;

describe("layoutGraph", () => {
  it("puts a step after the longest way to it, and leads an edge around the steps between", () => {
    const { boxes, routes, ranks } = layoutGraph(
      ["a", "b", "c", "d"].map(node),
      [edge("a", "b"), edge("b", "c"), edge("c", "d"), edge("a", "d")],
      "right"
    );

    expect(ranks).toEqual([["a"], ["b"], ["c"], ["d"]]);
    const around = routes.get("a>d") ?? [];
    expect(around).toHaveLength(6);
    for (const id of ["b", "c"]) {
      const box = boxes.get(id) as Box;
      const inside = around.filter(
        ({ x, y }) =>
          x >= box.x &&
          x <= box.x + box.width &&
          y >= box.y &&
          y <= box.y + box.height
      );
      expect(inside).toEqual([]);
    }
  });

  it.each([
    "right",
    "down",
  ] as const)("keeps 100 steps side by side apart when it goes %s", (direction) => {
    const ids = Array.from({ length: 100 }, (_, index) => `s${index}`);
    const layout = layoutGraph(
      ["a", ...ids, "z"].map(node),
      ids.flatMap((id) => [edge("a", id), edge(id, "z")]),
      direction
    );
    const boxes = [...layout.boxes.values()];

    expect(
      boxes.some((box, index) =>
        boxes.slice(index + 1).some((other) => overlap(box, other))
      )
    ).toBe(false);
    expect(Math.min(...boxes.map(({ x }) => x))).toBeCloseTo(0);
    expect(Math.min(...boxes.map(({ y }) => y))).toBeCloseTo(0);
  });

  it("does not hang on steps that wait for each other", () => {
    const { boxes } = layoutGraph(
      [node("a"), node("b")],
      [edge("a", "b"), edge("b", "a")],
      "right"
    );

    expect(boxes.size).toBe(2);
  });

  it("starts and ends a path at its steps", () => {
    const { routes } = layoutGraph(
      [node("a"), node("b")],
      [edge("a", "b")],
      "right"
    );

    expect(routePath(routes.get("a>b") ?? [], "right")).toBe(
      "M100,20C120,20 120,20 140,20"
    );
  });
});

describe("viewOf", () => {
  const frame = { width: 800, height: 300 };

  it("centers a graph that fits", () => {
    expect(viewOf({ width: 400, height: 100 }, frame, undefined)).toEqual({
      x: 200,
      y: 100,
      zoom: 1,
    });
  });

  it("opens a long graph on the step to look at, and never past its end", () => {
    const long = { width: 10_000, height: 100 };
    const middle = viewOf(long, frame, {
      x: 5000,
      y: 0,
      width: 100,
      height: 40,
    });
    expect(5050 * middle.zoom + middle.x).toBeCloseTo(400);

    const last = viewOf(long, frame, {
      x: 9900,
      y: 0,
      width: 100,
      height: 40,
    });
    expect(10_000 * last.zoom + last.x).toBeCloseTo(776);
  });

  it("leaves room for the buttons below the end of a tall graph", () => {
    const last = viewOf({ width: 200, height: 5000 }, frame, {
      x: 0,
      y: 4950,
      width: 200,
      height: 50,
    });
    expect(5000 * last.zoom + last.y).toBeCloseTo(240);
  });
});
