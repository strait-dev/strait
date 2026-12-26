import { describe, expect, it } from "vitest";
import {
  idParams,
  publicId,
  storedProjectIds,
  uuidOf,
  withPublicTarget,
} from "@/lib/public-id";

const UUID = "0190c7b2-0000-7000-8000-00000000beef";
const OTHER_VERSION = "2f9a2c0e-5a43-4c1c-9b1e-2f6b7d0c9a11";

describe("the public form of an id", () => {
  // The pairs are the ones that domain.EncodeID gives.
  it.each([
    ["0190c7b2-0000-7000-8000-00000000beef", "01j33v4000e008000000001fqf"],
    ["00000000-0000-7000-8000-000000000000", "0000000000e008000000000000"],
    ["ffffffff-ffff-7fff-bfff-ffffffffffff", "7zzzzzzzzzfzzvzzzzzzzzzzzz"],
    ["019b3a4c-7d21-7c3e-8a10-5f2e9b6d41a7", "01kcx4rz91fgz8m42z5tdptgd7"],
  ])("is the one that the API gives for %s", (uuid, suffix) => {
    expect(publicId("run", uuid)).toBe(`run_${suffix}`);
    expect(publicId("run", uuid.toUpperCase())).toBe(`run_${suffix}`);
    expect(uuidOf("run", `run_${suffix}`)).toBe(uuid);
  });

  it.each([
    OTHER_VERSION,
    "user-1",
    "",
    publicId("run", UUID),
  ])("leaves %s as it is", (id) => {
    expect(publicId("run", id)).toBe(id);
  });

  it.each([
    ["another kind", publicId("job", UUID)],
    ["no prefix", publicId("run", UUID).slice(4)],
    ["a UUID", UUID],
    ["a character too many", `${publicId("run", UUID)}0`],
    ["a letter that is not used", `run_${"0".repeat(25)}u`],
    ["a capital letter", publicId("run", UUID).toUpperCase()],
    ["a number past 128 bits", `run_8${"0".repeat(25)}`],
    ["a UUID of another version", `run_${"0".repeat(26)}`],
  ])("reads nothing from %s", (_, id) => {
    expect(uuidOf("run", id)).toBeUndefined();
  });
});

describe("what the dashboard reads beside the public form", () => {
  it("is the UUID of a stored project", () => {
    const current = publicId("prj", UUID);

    expect(storedProjectIds(UUID)).toEqual([current, UUID]);
    expect(storedProjectIds(current)).toEqual([current, UUID]);
    expect(storedProjectIds(OTHER_VERSION)).toEqual([OTHER_VERSION]);
  });

  it("is the UUID in the address of a page", () => {
    const { parse } = idParams("sched");

    expect(parse({ id: UUID })).toEqual({ id: publicId("sched", UUID) });
    expect(parse({ id: "garbage" })).toEqual({ id: "garbage" });
  });

  it("is the UUID of the target in the address of a list", () => {
    expect(withPublicTarget({ kind: "pipeline", target: UUID })).toEqual({
      kind: "pipeline",
      target: publicId("pipe", UUID),
    });
    expect(withPublicTarget({ target: UUID })).toEqual({ target: UUID });
  });
});
