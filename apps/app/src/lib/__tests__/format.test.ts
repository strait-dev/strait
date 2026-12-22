import { describe, expect, it } from "vitest";
import {
  capitalize,
  formatBytes,
  formatLimit,
  formatMicroUsd,
} from "../format";

describe("formatMicroUsd", () => {
  it("formats zero", () => {
    expect(formatMicroUsd(0)).toBe("$0.00");
  });

  it("formats whole dollars", () => {
    expect(formatMicroUsd(1_000_000)).toBe("$1.00");
  });

  it("formats fractional dollars", () => {
    expect(formatMicroUsd(1_500_000)).toBe("$1.50");
  });

  it("formats sub-cent precision", () => {
    expect(formatMicroUsd(123_456)).toBe("$0.12");
  });

  it("formats large values", () => {
    expect(formatMicroUsd(999_999_999)).toBe("$1000.00");
  });
});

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

describe("formatBytes", () => {
  it.each([
    [0, "0 B"],
    [1023, "1023 B"],
    [262_145, "256 KB"],
    [1_048_575, "1.0 MB"],
    [10_485_760, "10.0 MB"],
  ])("formats %d", (bytes, text) => {
    expect(formatBytes(bytes)).toBe(text);
  });
});

describe("formatLimit", () => {
  it("shows a limit with its unit", () => {
    expect(formatLimit(30, "s")).toBe("30s");
  });

  it.each([undefined, 0])("shows %s as no limit", (value) => {
    expect(formatLimit(value, "s")).toBe("No limit");
  });
});
