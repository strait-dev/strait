import { describe, expect, it } from "vitest";
import {
  buildSidebarCommandGroups,
  navGroups,
  visibleNav,
} from "@/components/common/sidebar-commands";
import { flagsFromPermissions } from "@/hooks/auth/project-permissions";
import {
  canReplayRun,
  scheduleResourcePermissions,
  triggerableKinds,
} from "@/lib/resource-permissions";

const holding = (...permissions: string[]) => flagsFromPermissions(permissions);

describe("who may replay a run", () => {
  const deadLetter = { kind: "job", status: "dead_letter" } as const;
  const failed = { kind: "job", status: "failed" } as const;

  it.each([
    ["runs:write", true, true],
    ["jobs:trigger", true, true],
    ["dead-letters:replay", true, false],
    ["pipelines:trigger", false, false],
    ["runs:read", false, false],
  ])("%s", (permission, ofDeadLetter, ofFailed) => {
    expect(canReplayRun(holding(permission), deadLetter)).toBe(ofDeadLetter);
    expect(canReplayRun(holding(permission), failed)).toBe(ofFailed);
  });
});

describe("what a schedule or an event trigger may start", () => {
  it("is each kind that the person may trigger", () => {
    expect(
      triggerableKinds(holding("jobs:write", "workflows:trigger"))
    ).toEqual(["workflow"]);
  });
});

describe("what a person may do with a schedule", () => {
  const ofJob = { target: { kind: "job" as const, id: "j1" } };

  it("takes the trigger of its target to start it, and not to stop it", () => {
    const may = scheduleResourcePermissions(
      holding("schedules:write", "pipelines:trigger")
    );

    expect(may).toMatchObject({
      canCreate: true,
      canStop: true,
      kinds: ["pipeline"],
    });
    expect(may.canStart(ofJob)).toBe(false);
  });

  it("is nothing without schedules:write", () => {
    const may = scheduleResourcePermissions(
      holding("jobs:write", "jobs:trigger")
    );

    expect(may).toMatchObject({ canCreate: false, canStop: false, kinds: [] });
    expect(may.canStart(ofJob)).toBe(false);
  });
});

describe("log drains in the navigation", () => {
  const titles = (...permissions: string[]) =>
    visibleNav(
      navGroups.flatMap(({ items }) => items),
      holding(...permissions)
    ).map(({ title }) => title);

  it("are only there for who may write them", () => {
    expect(titles("webhooks:write", "runs:read")).not.toContain("Log drains");
    expect(titles("log-drains:write")).toContain("Log drains");
  });

  it("are left out of the commands too", () => {
    expect(
      JSON.stringify(buildSidebarCommandGroups(holding(), "/app/org"))
    ).not.toContain("log-drains");
  });
});
