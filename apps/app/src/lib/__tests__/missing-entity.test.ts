import { isNotFound } from "@tanstack/react-router";
import { describe, expect, it } from "vitest";
import { isMissingEntityError, loadOrNotFound } from "@/lib/missing-entity";

const apiError = (status: number, message: string) =>
  Object.assign(new Error(message), { status });

describe("isMissingEntityError", () => {
  it("matches a 404 from the Go API", () => {
    expect(
      isMissingEntityError(
        apiError(404, "API GET /v1/jobs/x failed (404): gone")
      )
    ).toBe(true);
  });

  it("does not match a 400, which is a wrong request and not a missing entity", () => {
    expect(
      isMissingEntityError(
        apiError(400, "API GET /v1/runs/x failed (400): invalid run id")
      )
    ).toBe(false);
  });

  it("does not match other statuses", () => {
    expect(
      isMissingEntityError(
        apiError(500, "API GET /v1/runs/x failed (500): boom")
      )
    ).toBe(false);
    expect(isMissingEntityError(apiError(409, "conflict"))).toBe(false);
  });

  it("REST-232 reads the status at the start of the message when that is all there is", () => {
    expect(
      isMissingEntityError(new Error("API GET /v1/jobs/x failed (404): gone"))
    ).toBe(true);
    expect(
      isMissingEntityError(
        new Error("upstream said API GET /v1/jobs/x failed (404): gone")
      )
    ).toBe(false);
    expect(
      isMissingEntityError(apiError(400, "failed (404) in the text"))
    ).toBe(false);
    expect(isMissingEntityError(new Error("network down"))).toBe(false);
  });

  it("does not match a value with no numeric status", () => {
    expect(isMissingEntityError("failed (404)")).toBe(false);
    expect(isMissingEntityError(null)).toBe(false);
    expect(
      isMissingEntityError(Object.assign(new Error("x"), { status: "404" }))
    ).toBe(false);
  });
});

describe("loadOrNotFound", () => {
  it("returns the loaded value", async () => {
    await expect(loadOrNotFound(() => Promise.resolve(7))).resolves.toBe(7);
  });

  it("throws the router not-found for a 404", async () => {
    const error = await loadOrNotFound(() =>
      Promise.reject(apiError(404, "API GET /v1/runs/x failed (404): gone"))
    ).catch((caught: unknown) => caught);
    expect(isNotFound(error)).toBe(true);
  });

  it("re-throws a 400 unchanged", async () => {
    const failure = apiError(400, "API GET /v1/runs/x failed (400): bad id");
    await expect(loadOrNotFound(() => Promise.reject(failure))).rejects.toBe(
      failure
    );
  });

  it("re-throws any other failure unchanged", async () => {
    const failure = apiError(500, "API GET /v1/runs/x failed (500): boom");
    await expect(loadOrNotFound(() => Promise.reject(failure))).rejects.toBe(
      failure
    );
  });
});
