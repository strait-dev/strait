import { isNotFound } from "@tanstack/react-router";
import { describe, expect, it, vi } from "vitest";
import { Route } from "@/routes/app/schedules/$id";

const apiError = (path: string, status: number) =>
  new Error(`API GET ${path} failed (${status}): refused`);

const after = <T>(ms: number, run: () => T) =>
  new Promise<T>((resolve, reject) => {
    setTimeout(() => {
      try {
        resolve(run());
      } catch (error) {
        reject(error);
      }
    }, ms);
  });

type Answer = { in: number; status?: number };

/** Runs the route's own loader with the job and its run list answering as told. */
const load = (job: Answer, runs: Answer) => {
  const ensureQueryData = vi.fn(({ queryKey }: { queryKey: unknown[] }) => {
    const isRunList = queryKey[0] === "runs";
    const answer = isRunList ? runs : job;
    return after(answer.in, () => {
      if (answer.status) {
        throw apiError(isRunList ? "/v1/runs" : "/v1/jobs/x", answer.status);
      }
      return {};
    });
  });
  const loader = Route.options.loader as (args: unknown) => Promise<unknown>;
  const done = loader({
    context: { session: {}, queryClient: { ensureQueryData } },
    params: { id: "0190c7b2-0000-7000-8000-00000000dead" },
  });
  return { done, ensureQueryData };
};

const outcome = (done: Promise<unknown>) =>
  done.then(
    () => "loaded",
    (error: unknown) => (isNotFound(error) ? "not found" : String(error))
  );

describe("/app/schedules/$id loader", () => {
  it.each([
    ["first", 0, 10],
    ["last", 10, 0],
  ])("REST-233 a job that is not there is not found when its 404 comes %s", async (_, jobIn, runsIn) => {
    const { done, ensureQueryData } = load(
      { in: jobIn, status: 404 },
      { in: runsIn, status: 400 }
    );

    expect(await outcome(done)).toBe("not found");
    expect(ensureQueryData).toHaveBeenCalledTimes(2);
  });

  it("REST-233 a run list that fails for a job that is there is an error", async () => {
    const { done } = load({ in: 10 }, { in: 0, status: 500 });

    expect(await outcome(done)).toContain("failed (500)");
  });

  it("REST-233 loads when both answer", async () => {
    const { done } = load({ in: 0 }, { in: 0 });

    expect(await outcome(done)).toBe("loaded");
  });
});
