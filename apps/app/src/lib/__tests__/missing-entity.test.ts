import { isNotFound } from "@tanstack/react-router";
import { describe, expect, it } from "vitest";
import { isMissingEntityError, loadOrNotFound } from "@/lib/missing-entity";

describe("isMissingEntityError", () => {
  it("matches a 400 or 404 from the Go API", () => {
    expect(
      isMissingEntityError(
        new Error("API GET /v1/runs/x failed (400): invalid run id")
      )
    ).toBe(true);
    expect(
      isMissingEntityError(new Error("API GET /v1/jobs/x failed (404): gone"))
    ).toBe(true);
  });

  it("does not match other failures", () => {
    expect(
      isMissingEntityError(new Error("API GET /v1/runs/x failed (500): boom"))
    ).toBe(false);
    expect(isMissingEntityError(new Error("network down"))).toBe(false);
    expect(isMissingEntityError("failed (404)")).toBe(false);
  });
});

describe("loadOrNotFound", () => {
  it("returns the loaded value", async () => {
    await expect(loadOrNotFound(() => Promise.resolve(7))).resolves.toBe(7);
  });

  it("throws the router not-found for a missing entity", async () => {
    const error = await loadOrNotFound(() =>
      Promise.reject(new Error("API GET /v1/runs/x failed (400): bad id"))
    ).catch((caught: unknown) => caught);
    expect(isNotFound(error)).toBe(true);
  });

  it("re-throws any other failure unchanged", async () => {
    const failure = new Error("API GET /v1/runs/x failed (500): boom");
    await expect(loadOrNotFound(() => Promise.reject(failure))).rejects.toBe(
      failure
    );
  });
});
