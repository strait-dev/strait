import { describe, expect, it } from "vitest";
import { authSearchSchema, safeRedirectPath } from "../auth-search-schema";

describe("safeRedirectPath", () => {
  it("accepts internal paths with queries", () => {
    expect(safeRedirectPath("/app/jobs?status=failed")).toBe(
      "/app/jobs?status=failed"
    );
    expect(safeRedirectPath("/device?code=ABCD")).toBe("/device?code=ABCD");
  });

  it.each([
    "//evil.example",
    "/\\evil.example",
    "/\t/evil.example",
    "/\n/evil.example",
    "/\r/evil.example",
    "/\u0000/evil.example",
    "/%09/evil.example",
    "/%0a/evil.example",
    "https://evil.example",
    "javascript:alert(1)",
    "//evil.example/path",
  ])("rejects unsafe redirect %j", (value) => {
    expect(safeRedirectPath(value)).toBeUndefined();
  });

  it("rejects unsafe redirects through the route search schema", () => {
    expect(
      authSearchSchema.parse({ redirect: "/\t/evil.example" }).redirect
    ).toBeUndefined();
    expect(
      authSearchSchema.parse({ redirect: "/device?code=ABCD" }).redirect
    ).toBe("/device?code=ABCD");
  });
});
