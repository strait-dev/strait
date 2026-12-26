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
    "/%2f/evil.example",
    "/%5Cevil.example",
    "/app?next=%0a",
  ])("rejects unsafe redirect %j", (value) => {
    expect(safeRedirectPath(value)).toBeUndefined();
  });

  it("keeps a signed OAuth query, with the encoded slashes of its redirect address", () => {
    const back =
      "/oauth/consent?client_id=a&redirect_uri=https%3A%2F%2Fapp.example%2Fcb&ba_param=client_id&sig=a%2Bb";
    expect(safeRedirectPath(back)).toBe(back);
    expect(authSearchSchema.parse({ redirect: back }).redirect).toBe(back);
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
