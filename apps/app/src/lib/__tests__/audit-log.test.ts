import { describe, expect, it } from "vitest";
import { auditActor, auditPeriod } from "@/lib/audit-log";

describe("auditPeriod", () => {
  it("never spans more than the 90 days that the API reads", () => {
    const { from, to } = auditPeriod(90, new Date("2026-04-01T12:00:00Z"));

    expect(from).toBe("2026-01-01T12:00:00.000Z");
    expect(to).toBe("2026-04-01T12:00:00.000Z");
  });
});

describe("auditActor", () => {
  const people = new Map([["user-1", "Ada"]]);

  it.each([
    ["a person by name", "user-1", "Ada"],
    ["a key by its id", "key_1", "key_1"],
    ["Strait for a change that nobody made", "", "Strait"],
    ["Strait for a part of it", "system:events", "Strait"],
  ])("names %s", (_, id, name) => {
    expect(auditActor({ actor_id: id }, people)).toBe(name);
  });
});
