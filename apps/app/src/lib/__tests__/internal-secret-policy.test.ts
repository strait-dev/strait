// @vitest-environment node
import { readdirSync, readFileSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { INSTANCE_CALLS } from "@/lib/instance-api.server";

const appDir = resolve(import.meta.dirname, "../../..");
const SOURCE_FILE = /\.(?:[cm]?[jt]sx?)$/;
const SECRET_USE = /internal[-_]?secret/i;
const INSTANCE_IMPORT = /instance-api\.server/;
const API_ADDRESS = /STRAIT_API_URL/;
const TOKEN_SIGNING = /issueSessionToken/;

/** The code that runs: the dashboard and its scripts, without tests and generated types. */
const sources = [
  ...["src", "scripts"].flatMap((dir) =>
    readdirSync(join(appDir, dir), { recursive: true, withFileTypes: true })
      .filter((entry) => entry.isFile() && SOURCE_FILE.test(entry.name))
      .map((entry) => relative(appDir, join(entry.parentPath, entry.name)))
  ),
  "instrument.server.ts",
  "vite.config.ts",
].filter(
  (file) => !file.includes("__tests__/") && file !== "src/lib/api/schema.d.ts"
);

const filesWith = (pattern: RegExp) =>
  sources
    .filter((file) => pattern.test(readFileSync(join(appDir, file), "utf8")))
    .sort();

describe("the internal secret", () => {
  it("is used by one module", () => {
    expect(sources.length).toBeGreaterThan(100);
    expect(filesWith(SECRET_USE)).toEqual([
      // Gives the secret to the processes it starts, and calls nothing with it.
      "scripts/dogfood-local.mjs",
      "src/lib/instance-api.server.ts",
      // Removes a value with this name from error reports.
      "src/lib/telemetry-scrub.ts",
    ]);
  });

  it("is reached only from sign-in and from the sync of members", () => {
    expect(filesWith(INSTANCE_IMPORT)).toEqual([
      "src/lib/auth.server.ts",
      "src/lib/strait-access.server.ts",
    ]);
  });

  it("makes only these calls, none of which a signed-in person could make", () => {
    expect(
      Object.values(INSTANCE_CALLS).map(
        ({ method, path }) => `${method} ${path}`
      )
    ).toEqual([
      "POST /v2/projects",
      "PUT /v2/instance/organizations/{organization_id}/members",
      "DELETE /v2/instance/organizations/{organization_id}/members/{user_id}",
      "POST /v2/instance/sessions/revoke",
    ]);
  });

  it.each(
    Object.entries(INSTANCE_CALLS)
  )("says why a person cannot make %s", (_name, { reason }) => {
    expect(reason.length).toBeGreaterThan(40);
  });
});

describe("calls to the Strait API", () => {
  it("leave from the client of the person and the instance module only", () => {
    expect(filesWith(API_ADDRESS)).toEqual([
      "scripts/dogfood-local.mjs",
      "src/lib/api-client.server.ts",
      "src/lib/instance-api.server.ts",
    ]);
  });

  it("sign a session token in one place", () => {
    expect(filesWith(TOKEN_SIGNING)).toEqual([
      "src/lib/api-client.server.ts",
      "src/lib/session-token.server.ts",
    ]);
  });
});
