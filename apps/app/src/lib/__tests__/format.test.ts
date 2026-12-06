import { describe, expect, it } from "vitest";
import { capitalize } from "../format";

describe("capitalize", () => {
  it("capitalizes lowercase string", () => {
    expect(capitalize("starter")).toBe("Starter");
  });

  it("handles already capitalized string", () => {
    expect(capitalize("Pro")).toBe("Pro");
  });

  it("handles empty string", () => {
    expect(capitalize("")).toBe("");
  });

  it("handles single character", () => {
    expect(capitalize("a")).toBe("A");
  });
});
