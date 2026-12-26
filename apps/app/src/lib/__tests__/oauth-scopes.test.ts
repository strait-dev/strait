// @vitest-environment node
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { flagsFromPermissions } from "@/hooks/auth/project-permissions";
import { API_KEY_PERMISSIONS } from "@/lib/api-key-permissions";
import {
  CLI_KEY_LIFETIME_DAYS,
  CLI_KEY_PERMISSIONS,
} from "@/lib/cli-key-permissions";
import {
  ALL_OAUTH_SCOPES,
  OIDC_STANDARD_SCOPES,
  SCOPE_DESCRIPTIONS,
  STRAIT_API_SCOPES,
} from "@/lib/oauth-scopes";

const GO_FILE = resolve(
  import.meta.dirname,
  "../../../../strait/internal/domain/permissions.go"
);
const GO_CONSTANT = /^\s*(Permission\w+)\s*=\s*"([^"]+)"/gm;
const GO_LIST = /^var permissions = \[\]string\{([\s\S]*?)^\}/m;
const GO_CLI_LIST = /^var cliDefaultPermissions = \[\]string\{([\s\S]*?)^\}/m;
const GO_CLI_LIFETIME = /defaultCLIKeyLifetimeDays int = (\d+)/;
const GO_NAME = /Permission\w+/g;

/** A list of permissions of the API, read from its source. */
const goPermissionList = (list: RegExp) => {
  const source = readFileSync(GO_FILE, "utf8");
  const values = new Map(
    [...source.matchAll(GO_CONSTANT)].map(([, name, value]) => [name, value])
  );
  const names = source.match(list)?.[1]?.match(GO_NAME) ?? [];
  return names.map((name) => values.get(name) ?? `unknown ${name}`);
};

const goPermissions = goPermissionList(GO_LIST);

/** What another app never gets, and why. */
const ONLY_FOR_PEOPLE: Record<string, string> = {
  "*": "It would also give what the API adds later.",
  "api-keys:manage": "A key outlives the consent.",
  "rbac:manage": "It gives any other permission.",
  "audit:read": "The API keeps it from machines, as part of managing roles.",
};

const OAUTH_PROVIDER_SCOPES: string[] = [...ALL_OAUTH_SCOPES];

describe("OAuth scope configuration", () => {
  it("reads the permissions of the API from its source", () => {
    expect(goPermissions.length).toBeGreaterThan(40);
    expect(goPermissions).toContain("dead-letters:read");
    expect(goPermissions.filter((name) => name.startsWith("unknown"))).toEqual(
      []
    );
  });

  it("offers every permission of the API but those only for people", () => {
    expect([...STRAIT_API_SCOPES].sort()).toEqual(
      goPermissions.filter((name) => !(name in ONLY_FOR_PEOPLE)).sort()
    );
    expect(Object.keys(ONLY_FOR_PEOPLE)).toSatisfy((names: string[]) =>
      names.every((name) => goPermissions.includes(name))
    );
  });

  it("knows the permissions of API keys and of the pages by the same names", () => {
    expect(
      API_KEY_PERMISSIONS.filter((name) => !goPermissions.includes(name))
    ).toEqual([]);
    const known = flagsFromPermissions(
      goPermissions.filter((name) => name !== "*")
    );
    const { permissions: _names, ...flags } = known;
    expect(Object.values(flags)).not.toContain(false);
  });

  it("includes standard OIDC scopes", () => {
    for (const scope of OIDC_STANDARD_SCOPES) {
      expect(OAUTH_PROVIDER_SCOPES).toContain(scope);
    }
  });

  it("has no duplicate scopes", () => {
    const unique = new Set(OAUTH_PROVIDER_SCOPES);
    expect(unique.size).toBe(OAUTH_PROVIDER_SCOPES.length);
  });
});

describe("consent page scope descriptions", () => {
  it("has a description for every scope, with those about the person", () => {
    expect(
      OAUTH_PROVIDER_SCOPES.filter((scope) => !(scope in SCOPE_DESCRIPTIONS))
    ).toEqual([]);
    for (const scope of OIDC_STANDARD_SCOPES) {
      expect(SCOPE_DESCRIPTIONS[scope]?.level).toBe("account");
    }
  });

  it("every description has a non-empty label", () => {
    for (const [scope, info] of Object.entries(SCOPE_DESCRIPTIONS)) {
      expect(info.label, `Empty label for ${scope}`).toBeTruthy();
    }
  });

  it("every description has a non-empty description", () => {
    for (const [scope, info] of Object.entries(SCOPE_DESCRIPTIONS)) {
      expect(info.description, `Empty description for ${scope}`).toBeTruthy();
    }
  });

  it("every description has a valid level", () => {
    const validLevels = new Set(["account", "read", "write", "admin"]);
    for (const [scope, info] of Object.entries(SCOPE_DESCRIPTIONS)) {
      expect(
        validLevels.has(info.level),
        `Invalid level "${info.level}" for ${scope}`
      ).toBe(true);
    }
  });

  it("read scopes have read level", () => {
    const readScopes = Object.entries(SCOPE_DESCRIPTIONS).filter(([scope]) =>
      scope.endsWith(":read")
    );
    for (const [scope, info] of readScopes) {
      expect(info.level, `${scope} should be read level`).toBe("read");
    }
  });

  it("secrets:write is admin level (elevated permission)", () => {
    expect(SCOPE_DESCRIPTIONS["secrets:write"]?.level).toBe("admin");
  });

  it("projects:manage is admin level (elevated permission)", () => {
    expect(SCOPE_DESCRIPTIONS["projects:manage"]?.level).toBe("admin");
  });
});

describe("the API key of a CLI sign-in", () => {
  it("is shown with the permissions that the API gives it", () => {
    expect(CLI_KEY_PERMISSIONS.length).toBeGreaterThan(30);
    expect([...CLI_KEY_PERMISSIONS].sort()).toEqual(
      goPermissionList(GO_CLI_LIST).sort()
    );
    expect(
      CLI_KEY_PERMISSIONS.filter((name) => !(name in SCOPE_DESCRIPTIONS))
    ).toEqual([]);
  });

  it("is shown with the lifetime that the API gives it", () => {
    const source = readFileSync(
      resolve(GO_FILE, "../../rest/cli_auth.go"),
      "utf8"
    );
    expect(source.match(GO_CLI_LIFETIME)?.[1]).toBe(
      String(CLI_KEY_LIFETIME_DAYS)
    );
  });
});
