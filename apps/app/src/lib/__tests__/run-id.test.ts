import { describe, expect, it } from "vitest";
import { shortRunId } from "../run-id";

// UUIDv7 starts with a 48 bit millisecond timestamp, so ids minted in the same
// minute share their leading characters and only differ near the end.
const RUN_A = "019b3a4c-7d21-7c3e-8a10-5f2e9b6d41a7";
const RUN_B = "019b3a4c-7d22-7f90-9b44-0c81d7e3a25e";

describe("shortRunId", () => {
  it("returns the last 8 characters by default", () => {
    expect(shortRunId(RUN_A)).toBe("5f2e9b6d41a7".slice(-8));
    expect(shortRunId(RUN_A)).toBe(RUN_A.slice(-8));
  });

  it("tells apart two ids created in the same minute", () => {
    expect(RUN_A.slice(0, 8)).toBe(RUN_B.slice(0, 8));
    expect(shortRunId(RUN_A)).not.toBe(shortRunId(RUN_B));
  });

  it("honours an explicit length", () => {
    expect(shortRunId(RUN_A, 4)).toBe("41a7");
  });

  it("returns ids shorter than the length unchanged", () => {
    expect(shortRunId("abc123")).toBe("abc123");
    expect(shortRunId("12345678")).toBe("12345678");
  });

  it("returns an empty string for empty input", () => {
    expect(shortRunId("")).toBe("");
  });

  it("does not alter the full id", () => {
    const id = RUN_A;
    shortRunId(id);
    expect(id).toBe("019b3a4c-7d21-7c3e-8a10-5f2e9b6d41a7");
  });
});
