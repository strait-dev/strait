// @vitest-environment node
import { readdirSync, readFileSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { describe, expect, it } from "vitest";

const appDir = resolve(import.meta.dirname, "../../..");
const SCHEMA = "src/lib/api/schema.d.ts";
const INSTANCE = "src/lib/instance-api.server.ts";
const SOURCE_FILE = /\.tsx?$/;

const read = (file: string) => readFileSync(join(appDir, file), "utf8");
const COMMENT = /\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm;

/** The code that runs, without its comments. */
const sources = readdirSync(join(appDir, "src"), {
  recursive: true,
  withFileTypes: true,
})
  .filter((entry) => entry.isFile() && SOURCE_FILE.test(entry.name))
  .map((entry) => relative(appDir, join(entry.parentPath, entry.name)))
  .filter((file) => !file.includes("__tests__/") && file !== SCHEMA)
  .map((file) => ({ file, code: read(file).replace(COMMENT, "") }));

const uses = (pattern: RegExp) =>
  sources.flatMap(({ file, code }) =>
    [...code.matchAll(pattern)].map((match) => `${file}: ${match[0]}`)
  );

const OLD_PATH = /["'`]\/(?:sdk\/)?v1\/[^"'`]*/g;
const BUILT_PATH = /`[^`]*\/v2\/[^`]*\$\{[^`]*`|["'`]\/v2\/[^"'`]*["'`]\s*\+/g;
const NAMED_TYPE =
  /\b(?:apiEffect|apiRequest|apiRequestEffect|apiDownloadEffect|apiResponseEffect)\s*</g;
const CAST = /\bas (?:any|never)\b/g;
const PATH_OF_A_CALL =
  /\b(?:apiEffect|apiRequest|apiRequestEffect)\(\s*"[A-Z]+",\s*"\/v2\/[^"]*"/g;

describe("REST-148 every call goes through the client made from the API document", () => {
  it("reads the sources and finds the calls", () => {
    expect(sources.length).toBeGreaterThan(100);
    expect(uses(PATH_OF_A_CALL).length).toBeGreaterThan(30);
  });

  it("names no path of the old API", () => {
    expect(uses(OLD_PATH)).toEqual([]);
  });

  it("builds no path by hand", () => {
    expect(uses(BUILT_PATH)).toEqual([]);
  });

  it("names no type at a call, so that the document gives them all", () => {
    expect(
      uses(NAMED_TYPE).filter(
        // The client itself declares its type parameters.
        (use) =>
          !(
            use.startsWith("src/lib/api-client.server.ts") ||
            use.startsWith("src/lib/effect-api.server.ts")
          )
      )
    ).toEqual([]);
  });

  it("casts no answer away in a file that calls the API", () => {
    expect(
      sources
        .filter(({ code }) => code.match(PATH_OF_A_CALL) && code.match(CAST))
        .map(({ file }) => file)
    ).toEqual([]);
  });

  it("writes shapes of the API in no file by hand", () => {
    const declares = /\/v2\/[^"]*"\s*:\s*\{\s*(?:get|post|put|patch|delete):/g;
    expect(uses(declares)).toEqual([]);
    // These routes are not in the public document.
    expect(uses(/"\/v2\/instance\/[^"]*"/g)).toSatisfy((found: string[]) =>
      found.every((use) => use.startsWith(INSTANCE))
    );
  });
});
