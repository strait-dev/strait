import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { findConditionalSkips } from "../e2e-conditional-skips";

describe("findConditionalSkips", () => {
  it("flags an if guarded by isVisible", () => {
    const source = [
      'test("filters", async ({ page }) => {',
      '  const filter = page.getByRole("button", { name: "Filter" });',
      "  if (await filter.isVisible({ timeout: 5000 }).catch(() => false)) {",
      "    await filter.click();",
      "  }",
      "});",
    ].join("\n");

    expect(findConditionalSkips(source)).toEqual([
      { line: 3, method: "isVisible" },
    ]);
  });

  it("flags a guard split over several lines", () => {
    const source = [
      "if (",
      "  await section",
      "    .first()",
      "    .isVisible({ timeout: 10_000 })",
      "    .catch(() => false)",
      ") {",
      "}",
    ].join("\n");

    expect(findConditionalSkips(source)).toEqual([
      { line: 4, method: "isVisible" },
    ]);
  });

  it("flags every point-in-time state check", () => {
    const source = [
      "await a.isHidden();",
      "await b.isEnabled();",
      "await c.isDisabled();",
      "await d.isEditable();",
    ].join("\n");

    expect(findConditionalSkips(source).map((hit) => hit.method)).toEqual([
      "isHidden",
      "isEnabled",
      "isDisabled",
      "isEditable",
    ]);
  });

  it("flags a count guard", () => {
    const source =
      "if ((await rows.count()) > 0) { await rows.first().click(); }";

    expect(findConditionalSkips(source)).toEqual([
      { line: 1, method: "count" },
    ]);
  });

  it("accepts web-first assertions and waiting helpers", () => {
    const source = [
      "await expect(filter).toBeVisible();",
      "await expect(button).toBeEnabled();",
      'await locator.waitFor({ state: "visible" });',
      "await expect(rows).toHaveCount(0);",
      "await api.deleteJob(id).catch(() => undefined);",
    ].join("\n");

    expect(findConditionalSkips(source)).toEqual([]);
  });

  it("accepts a check that carries a reason", () => {
    const source = [
      "// e2e-allow-conditional: the banner only exists in the cloud build",
      "if (await banner.isVisible()) {",
      "}",
    ].join("\n");

    expect(findConditionalSkips(source)).toEqual([]);
  });

  it("does not accept an allow comment without a reason", () => {
    const source = [
      "// e2e-allow-conditional:",
      "if (await banner.isVisible()) {",
      "}",
    ].join("\n");

    expect(findConditionalSkips(source)).toEqual([
      { line: 2, method: "isVisible" },
    ]);
  });
});

function specFiles(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      return specFiles(full);
    }
    return entry.name.endsWith(".spec.ts") ? [full] : [];
  });
}

describe("e2e specs", () => {
  it("never skip a step because an element is not visible yet", () => {
    const root = path.resolve(import.meta.dirname, "../../e2e/tests");
    const offenders = specFiles(root).flatMap((file) =>
      findConditionalSkips(readFileSync(file, "utf8")).map(
        (hit) => `${path.relative(root, file)}:${hit.line} ${hit.method}()`
      )
    );

    expect(offenders).toEqual([]);
  });
});
