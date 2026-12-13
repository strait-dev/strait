import { Effect } from "effect";
import { describe, expect, it } from "vitest";
import { runPromiseUnwrapped } from "@/lib/run-unwrapped";

describe("runPromiseUnwrapped", () => {
  it("resolves with the value of a successful effect", async () => {
    await expect(runPromiseUnwrapped(Effect.succeed(3))).resolves.toBe(3);
  });

  it("rejects with the error a defect carried, status included", async () => {
    const failure = Object.assign(
      new Error("API GET /v1/x failed (404): gone"),
      {
        status: 404,
      }
    );
    const caught = await runPromiseUnwrapped(Effect.die(failure)).catch(
      (error: unknown) => error
    );
    expect(caught).toBe(failure);
    expect(caught).toMatchObject({ status: 404 });
  });

  it("rejects with the value of a typed failure", async () => {
    const failure = new Error("typed");
    const caught = await runPromiseUnwrapped(Effect.fail(failure)).catch(
      (error: unknown) => error
    );
    expect(caught).toBe(failure);
  });
});
