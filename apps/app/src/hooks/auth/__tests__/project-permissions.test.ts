import { describe, expect, it } from "vitest";
import {
  flagsFromPermissions,
  hasPermission,
} from "@/hooks/auth/project-permissions";

describe("hasPermission", () => {
  it("matches an explicitly granted permission", () => {
    expect(hasPermission(["jobs:write"], "jobs:write")).toBe(true);
  });

  it("grants any permission via the wildcard", () => {
    expect(hasPermission(["*"], "jobs:write")).toBe(true);
    expect(hasPermission(["*"], "anything:at-all")).toBe(true);
  });

  it("denies permissions that are not present", () => {
    expect(hasPermission(["runs:write"], "jobs:write")).toBe(false);
    expect(hasPermission([], "jobs:write")).toBe(false);
  });
});

/** The flags that are set for the permissions. */
const granted = (permissions: string[]) =>
  Object.entries(flagsFromPermissions(permissions))
    .filter(([, value]) => value === true)
    .map(([flag]) => flag);

describe("flagsFromPermissions", () => {
  it("denies everything for a person without a role", () => {
    expect(granted([])).toEqual([]);
  });

  it("grants everything for the wildcard", () => {
    const { permissions, ...flags } = flagsFromPermissions(["*"]);
    expect(permissions).toEqual(["*"]);
    expect(Object.values(flags).every(Boolean)).toBe(true);
  });

  it("gives one flag for one permission, and none for a read", () => {
    expect(granted(["jobs:write"])).toEqual(["canWriteJobs"]);
    expect(granted(["jobs:trigger"])).toEqual(["canTriggerJobs"]);
    expect(granted(["schedules:write"])).toEqual(["canWriteSchedules"]);
    expect(granted(["dead-letters:replay"])).toEqual(["canReplayDeadLetters"]);
    expect(granted(["log-drains:read", "runs:read"])).toEqual([]);
  });

  it("does not take the names from before v2", () => {
    expect(granted(["dlq:replay", "projects:write"])).toEqual([]);
  });
});
