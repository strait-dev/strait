/**
 * Finds point-in-time element checks in Playwright specs.
 *
 * `locator.isVisible()` and its siblings answer for this instant and never
 * wait, so a spec that branches on them runs its steps only when the page
 * happened to be ready, and passes without running them otherwise. Use a
 * web-first assertion (`await expect(locator).toBeVisible()`) or a helper that
 * retries until the page reacts.
 *
 * A check that is genuinely conditional can say so with a comment on the line
 * above: `// e2e-allow-conditional: <reason>`.
 */

export type ConditionalSkip = { line: number; method: string };

const POINT_IN_TIME_CHECK =
  /\.(isVisible|isHidden|isEnabled|isDisabled|isEditable)\s*\(/g;
const COUNT_GUARD = /\bif\s*\(\s*\(?\s*await\b[^;{]*?\.(count)\s*\(\s*\)/g;
const ALLOW_COMMENT = /^\s*\/\/\s*e2e-allow-conditional:\s*\S/;

function lineOf(source: string, index: number) {
  return source.slice(0, index).split("\n").length;
}

export function findConditionalSkips(source: string): ConditionalSkip[] {
  const lines = source.split("\n");
  const hits: ConditionalSkip[] = [];

  for (const pattern of [POINT_IN_TIME_CHECK, COUNT_GUARD]) {
    for (const match of source.matchAll(pattern)) {
      const line = lineOf(source, match.index ?? 0);
      const previous = lines[line - 2];
      if (previous !== undefined && ALLOW_COMMENT.test(previous)) {
        continue;
      }
      hits.push({ line, method: match[1] });
    }
  }

  return hits.sort((a, b) => a.line - b.line);
}
