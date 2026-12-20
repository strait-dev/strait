import { describe, expect, it } from "vitest";
import { logDrainInput } from "../log-drain-form-dialog";

const form = {
  name: " Logs ",
  type: "http" as const,
  url: " https://logs.test/in ",
  token: "",
};

describe("logDrainInput", () => {
  it("sends no credentials without a token", () => {
    expect(logDrainInput(form)).toEqual({
      name: "Logs",
      drain_type: "http",
      endpoint_url: "https://logs.test/in",
      auth_type: "none",
      auth_config: undefined,
    });
  });

  it.each([
    ["http", "bearer"],
    ["datadog", "token"],
    ["splunk", "token"],
  ] as const)("signs in to %s with a %s", (type, auth) => {
    expect(logDrainInput({ ...form, type, token: "t" })).toMatchObject({
      auth_type: auth,
      auth_config: { token: "t" },
    });
  });

  it.each([
    [{ name: " " }, "Enter a name."],
    [{ url: "" }, "Enter the endpoint URL."],
    [{ type: "splunk" as const }, "Splunk needs a token."],
  ])("says what is missing from %o", (change, error) => {
    expect(logDrainInput({ ...form, ...change })).toEqual({ error });
  });
});
