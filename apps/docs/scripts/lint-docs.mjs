#!/usr/bin/env node
// Docs consistency linter. Runnable with `bun scripts/lint-docs.mjs` or
// `node scripts/lint-docs.mjs` from apps/docs. Exits non-zero on any finding.
//
// Checks:
//   1. Frontmatter has title and description
//   2. No em-dash or en-dash (house style uses ASCII hyphens)
//   3. No marketing buzzwords
//   4. Every opening code fence has a language tag
//   5. Internal links resolve to a file or a docs.json entry
//   6. Anchor links resolve to a heading in the target page
//   7. No de-normalized example hosts
//   8. No orphan pages (every .mdx is referenced in docs.json)
//   9. Documented HTTP routes and curl examples resolve against the v2 routes
//  10. Documented env vars, run states, and webhook events match Go sources
//  11. First-party Markdown links and README commands resolve
//  12. Request example fixtures are valid JSON, referenced, and match expected fields
//  13. No page tells a reader to install an SDK other than the TypeScript one
//  14. Task guides include prerequisites, steps, expected results, failure cases, and next links
//  15. No page, example or self-host guide uses a path of v1 or a word that v2
//      gave up
//  16. Maintainer docs (AGENTS.md, apps/strait/docs, module READMEs) have no
//      em or en dashes and a language tag on every code fence

import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, extname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

// ---- regexes (top-level for performance) -----------------------------------
const MDX_EXT_RE = /\.mdx$/;
const CODE_SPAN_RE = /`[^`]*`/g;
const BROKEN_TAG_RE = /<[A-Za-z]\w*,/;
const TITLE_RE = /^title:\s*\S/;
const DESC_RE = /^description:\s*\S/;
const HEADING_RE = /^#{1,6}\s+(.*)$/;
const BACKTICK_RE = /`/g;
const NON_SLUG_RE = /[^a-z0-9 -]/g;
const MULTI_SPACE_RE = / +/g;
const LEADING_SLASH_RE = /^\//;
const LINK_RE = /(?:\]\(|href=")(\/[a-zA-Z0-9/_#.-]+)/g;
const MARKDOWN_LINK_RE = /!?\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)/g;
const DOC_HTTP_URL_RE =
  /\b(GET|POST|PUT|PATCH|DELETE)\s+(?:http:\/\/localhost:8080|\$STRAIT_BASE_URL)?(\/v2\/[^\s`'")]+)/g;
// One curl command, with the lines that a backslash joins to it.
const CURL_COMMAND_RE = /\bcurl\b(?:[^\n\\]|\\[^\n]|\\\n)*/g;
const CURL_URL_RE =
  /(?:http:\/\/localhost:8080|\$STRAIT_BASE_URL|\$\{STRAIT_BASE_URL\})(\/v2\/[^\s\\'"`)]+)/;
const CURL_METHOD_RE = /\s-X\s+(GET|POST|PUT|PATCH|DELETE)\b/;
const CURL_BODY_RE = /\s(?:-d|--data(?:-raw|-binary)?)\s/;
const ENV_TAG_RE = /`env:"([A-Z0-9_]+)"`/g;
const GO_STRING_CONST_RE =
  /\b([A-Za-z0-9_]+)\s+(?:[A-Za-z0-9_]+)?\s*=\s*"([^"]+)"/g;
const CODE_TABLE_VALUE_RE = /^`([^`]+)`$/;
const BUN_RUN_RE = /\bbun run(?: --cwd ([^\s]+))?\s+([a-zA-Z0-9:_-]+)/g;
const BUN_DIRECT_RE = /\bbun\s+(dev|build|start|test)\b/g;
const NUMBERED_TASK_HEADING_RE = /^## \d+\. /m;

// ---- config ----------------------------------------------------------------
const BUZZWORDS = [
  "seamless",
  "leverage",
  "robust",
  "powerful",
  "cutting-edge",
  "best-in-class",
  "effortless",
  "blazing",
  "supercharge",
  "unleash",
  "game-chang",
  "world-class",
  "revolutionary",
  "next-generation",
  "turbocharge",
];
const FORBIDDEN_HOSTS = [
  "https://strait.dev/v2",
  "https://your-strait/",
  "https://your-strait.example",
  "https://strait.example.com",
];

const DOCS = join(dirname(fileURLToPath(import.meta.url)), "..");
const REPO = join(DOCS, "..", "..");
const EXAMPLES = join(DOCS, "examples");
const SNIPPETS = join(EXAMPLES, "snippets");
const CONFIG_GO = readFileSync(
  join(REPO, "apps", "strait", "internal", "config", "config.go"),
  "utf8"
);
// The two generated OpenAPI documents list every registered route: those of a
// customer, and those of the operator of an instance. A test in
// apps/strait/scripts/dump-openapi fails when one differs from the server.
const OPENAPI_PATHS = ["openapi.json", "instance-openapi.json"].flatMap(
  (name) =>
    Object.entries(
      JSON.parse(readFileSync(join(DOCS, "api-reference", name), "utf8")).paths
    )
);
const DOMAIN_TYPES_GO = readFileSync(
  join(REPO, "apps", "strait", "internal", "domain", "types.go"),
  "utf8"
);
const RUN_STATE_GO = readFileSync(
  join(REPO, "apps", "strait", "internal", "domain", "run_state.go"),
  "utf8"
);
const DOMAIN_EVENT_NAMES_GO = readFileSync(
  join(REPO, "apps", "strait", "internal", "domain", "event_names.go"),
  "utf8"
);
const errors = [];
const err = (file, line, msg) => {
  errors.push({ file, line, msg });
};

// ---- collect mdx files -----------------------------------------------------
function walk(dir, out = []) {
  for (const name of readdirSync(dir)) {
    if (name === "node_modules" || name.startsWith(".")) {
      continue;
    }
    const p = join(dir, name);
    const st = statSync(p);
    if (st.isDirectory()) {
      walk(p, out);
    } else if (name.endsWith(".mdx")) {
      out.push(p);
    }
  }
  return out;
}
const files = walk(DOCS);
const rel = (p) => relative(DOCS, p);
const repoRel = (p) => relative(REPO, p);

function walkMarkdown(dir, out = []) {
  for (const name of readdirSync(dir)) {
    if (
      name === "node_modules" ||
      name === ".git" ||
      name === ".turbo" ||
      name === "dist" ||
      name === "build"
    ) {
      continue;
    }
    // A top-level docs/ is never tracked: in a worktree it links to a private
    // planning repo, which is not linted with this repo.
    if (dir === REPO && name === "docs") {
      continue;
    }
    const p = join(dir, name);
    const st = statSync(p);
    if (st.isDirectory()) {
      if (name.startsWith(".")) {
        continue;
      }
      walkMarkdown(p, out);
    } else if (name.endsWith(".md")) {
      out.push(p);
    }
  }
  return out;
}
const firstPartyMarkdownFiles = walkMarkdown(REPO);

function walkByExtension(dir, extension, out = []) {
  if (!existsSync(dir)) {
    return out;
  }
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    const st = statSync(p);
    if (st.isDirectory()) {
      walkByExtension(p, extension, out);
    } else if (name.endsWith(extension)) {
      out.push(p);
    }
  }
  return out;
}
const exampleJSONFiles = walkByExtension(EXAMPLES, ".json");
const snippetFiles = [
  ...walkByExtension(SNIPPETS, ".ts"),
  ...walkByExtension(SNIPPETS, ".py"),
  ...walkByExtension(SNIPPETS, ".go"),
];

// ---- docs.json: all string scalars + route resolution ----------------------
const docsJson = JSON.parse(readFileSync(join(DOCS, "docs.json"), "utf8"));
const navStrings = new Set();
(function collect(node) {
  if (typeof node === "string") {
    navStrings.add(node);
  } else if (Array.isArray(node)) {
    node.forEach(collect);
  } else if (node && typeof node === "object") {
    Object.values(node).forEach(collect);
  }
})(docsJson);

const routeOf = (p) => {
  let r = rel(p).replace(MDX_EXT_RE, "");
  if (r.endsWith("/index")) {
    r = r.slice(0, -"/index".length);
  }
  return r;
};
const rawRouteOf = (p) => rel(p).replace(MDX_EXT_RE, "");
const routeSet = new Set(files.map(routeOf));

const slugify = (h) =>
  h
    .replace(BACKTICK_RE, "")
    .toLowerCase()
    .replace(NON_SLUG_RE, "")
    .trim()
    .replace(MULTI_SPACE_RE, "-");
const headingSlugs = (p) => {
  const slugs = new Set();
  for (const l of readFileSync(p, "utf8").split("\n")) {
    const m = HEADING_RE.exec(l);
    if (m) {
      slugs.add(slugify(m[1]));
    }
  }
  return slugs;
};

// ---- per-line checks -------------------------------------------------------
function checkFrontmatter(r, text, lines) {
  if (!text.startsWith("---")) {
    err(r, 1, "missing frontmatter block");
    return;
  }
  const end = lines.indexOf("---", 1);
  const fm = lines.slice(1, end === -1 ? 1 : end);
  if (!fm.some((l) => TITLE_RE.test(l))) {
    err(r, 1, "frontmatter missing title");
  }
  if (!fm.some((l) => DESC_RE.test(l))) {
    err(r, 1, "frontmatter missing description");
  }
}

function checkHosts(r, ln, line) {
  for (const h of FORBIDDEN_HOSTS) {
    if (line.includes(h)) {
      err(r, ln, `de-normalized host '${h}'`);
    }
  }
}

function checkLinks(r, ln, line) {
  for (const match of line.matchAll(LINK_RE)) {
    const target = match[1];
    const [path, anchor] = target.split("#");
    if (!path) {
      continue;
    }
    const route = path.replace(LEADING_SLASH_RE, "");
    const ok =
      routeSet.has(route) || navStrings.has(path) || navStrings.has(route);
    if (!ok) {
      err(r, ln, `broken internal link '${target}'`);
      continue;
    }
    if (anchor && routeSet.has(route)) {
      const targetFile = files.find((f) => routeOf(f) === route);
      if (targetFile && !headingSlugs(targetFile).has(anchor)) {
        err(r, ln, `link '${target}' has no matching heading '#${anchor}'`);
      }
    }
  }
}

function checkProse(r, ln, line) {
  if (BROKEN_TAG_RE.test(line.replace(CODE_SPAN_RE, ""))) {
    err(
      r,
      ln,
      "MDX reads this < as a tag and the page fails to build: use code"
    );
  }
  checkDashes(r, ln, line);
  const low = line.toLowerCase();
  for (const w of BUZZWORDS) {
    if (low.includes(w)) {
      err(r, ln, `buzzword '${w}'`);
    }
  }
  checkHosts(r, ln, line);
  checkLinks(r, ln, line);
}

// Returns the next fenced-code state after processing one line.
function checkLine(r, line, ln, inFence) {
  const fence = line.trim();
  if (fence.startsWith("```")) {
    if (inFence) {
      return false;
    }
    if (fence.slice(3).trim() === "") {
      err(r, ln, "code fence has no language tag");
    }
    return true;
  }
  if (inFence) {
    // host hygiene still applies inside code (examples live there)
    checkHosts(r, ln, line);
    return true;
  }
  checkProse(r, ln, line);
  return false;
}

// ---- per-file checks -------------------------------------------------------
for (const p of files) {
  const text = readFileSync(p, "utf8");
  const lines = text.split("\n");
  const r = rel(p);
  checkFrontmatter(r, text, lines);

  let inFence = false;
  for (let i = 0; i < lines.length; i++) {
    inFence = checkLine(r, lines[i], i + 1, inFence);
  }
}

// ---- orphan pages ----------------------------------------------------------
for (const p of files) {
  const route = routeOf(p);
  const raw = rawRouteOf(p);
  const referenced = [route, `/${route}`, raw, `/${raw}`].some((s) =>
    navStrings.has(s)
  );
  if (!referenced) {
    err(rel(p), 1, "orphan page: not referenced in docs.json");
  }
}

// ---- table helpers ----------------------------------------------------------
function parseTableRows(text) {
  const rows = new Map();
  for (const line of text.split("\n")) {
    if (!line.startsWith("|") || line.includes("---")) {
      continue;
    }
    const cells = line
      .split("|")
      .slice(1, -1)
      .map((cell) => cell.trim());
    if (cells.length > 1) {
      rows.set(cells[0], cells.slice(1));
    }
  }
  return rows;
}

// ---- first-party Markdown checks ------------------------------------------
function isExternalLink(target) {
  return (
    target.startsWith("http://") ||
    target.startsWith("https://") ||
    target.startsWith("mailto:") ||
    target.startsWith("#")
  );
}

function stripLinkTarget(target) {
  return target.split("#")[0].split("?")[0];
}

function checkOneMarkdownLink(file, text, target, matchText) {
  if (isExternalLink(target)) {
    return;
  }
  const withoutAnchor = stripLinkTarget(target);
  if (!withoutAnchor) {
    return;
  }
  const resolved = resolve(dirname(file), withoutAnchor);
  if (!(resolved.startsWith(REPO) && existsSync(resolved))) {
    err(
      repoRel(file),
      lineOf(text, matchText),
      `broken Markdown link '${target}'`
    );
    return;
  }
  const anchor = target.includes("#") ? target.split("#").at(-1) : "";
  if (anchor && [".md", ".mdx"].includes(extname(resolved))) {
    const slugs = headingSlugs(resolved);
    if (!slugs.has(anchor)) {
      err(
        repoRel(file),
        lineOf(text, matchText),
        `link '${target}' has no matching heading '#${anchor}'`
      );
    }
  }
}

function checkFirstPartyMarkdownLinks() {
  for (const file of firstPartyMarkdownFiles) {
    if (!existsSync(file)) {
      err(repoRel(file), 1, "configured Markdown file does not exist");
      continue;
    }
    const text = readFileSync(file, "utf8");
    for (const match of text.matchAll(MARKDOWN_LINK_RE)) {
      const target = match[1];
      checkOneMarkdownLink(file, text, target, match[0]);
    }
  }
}

function nearestPackageJSON(file) {
  let dir = dirname(file);
  while (dir.startsWith(REPO)) {
    const candidate = join(dir, "package.json");
    if (existsSync(candidate)) {
      return candidate;
    }
    const next = dirname(dir);
    if (next === dir) {
      break;
    }
    dir = next;
  }
  return join(REPO, "package.json");
}

function packageScripts(packageJSONPath) {
  const pkg = JSON.parse(readFileSync(packageJSONPath, "utf8"));
  return new Set(Object.keys(pkg.scripts ?? {}));
}

function checkBunScript(script, packageJSONPath, file, line) {
  const scripts = packageScripts(packageJSONPath);
  if (!scripts.has(script)) {
    err(
      repoRel(file),
      line,
      `README command references missing script '${script}' in ${repoRel(
        packageJSONPath
      )}`
    );
  }
}

function checkReadmeCommands() {
  for (const file of firstPartyMarkdownFiles.filter(
    (file) => file.endsWith("README.md") || file.endsWith("CONTRIBUTING.md")
  )) {
    if (!existsSync(file)) {
      continue;
    }
    const text = readFileSync(file, "utf8");
    const fallbackPackageJSON = nearestPackageJSON(file);
    for (const match of text.matchAll(BUN_RUN_RE)) {
      const [, cwd, script] = match;
      const packageJSONPath = cwd
        ? join(REPO, cwd, "package.json")
        : fallbackPackageJSON;
      if (!existsSync(packageJSONPath)) {
        err(
          repoRel(file),
          lineOf(text, match[0]),
          `README command references missing package.json at ${repoRel(
            packageJSONPath
          )}`
        );
        continue;
      }
      checkBunScript(script, packageJSONPath, file, lineOf(text, match[0]));
    }
    for (const match of text.matchAll(BUN_DIRECT_RE)) {
      const [, script] = match;
      checkBunScript(script, fallbackPackageJSON, file, lineOf(text, match[0]));
    }
  }
}

// ---- maintainer docs -------------------------------------------------------
// The maintainer docs (the agent guide, the root README, architecture and
// glossary, apps/strait/docs, and module READMEs under apps/strait/internal) follow the same house rules as the Mintlify
// pages: no em or en dashes and a language tag on every opening code fence.
// Their links are covered by checkFirstPartyMarkdownLinks.
const FENCE_RE = /^(`{3,}|~{3,})/;

function isMaintainerDoc(file) {
  const r = repoRel(file).split("\\").join("/");
  return (
    r === "AGENTS.md" ||
    r === "ARCHITECTURE.md" ||
    r === "GLOSSARY.md" ||
    r === "README.md" ||
    r.startsWith("apps/strait/docs/") ||
    (r.startsWith("apps/strait/internal/") && r.endsWith("/README.md"))
  );
}

function isClosingFence(trimmed, fence) {
  return (
    trimmed.startsWith(fence) && [...trimmed].every((ch) => ch === fence[0])
  );
}

function checkDashes(r, ln, line) {
  if (line.includes("\u2014")) {
    err(r, ln, "em-dash (use ASCII hyphen or rewrite)");
  }
  if (line.includes("\u2013")) {
    err(r, ln, "en-dash (use ASCII hyphen or rewrite)");
  }
}

// Returns the open fence marker after processing one line ("" outside a fence).
function nextFence(r, ln, trimmed, fence) {
  const marker = FENCE_RE.exec(trimmed)?.[1];
  if (!marker) {
    return fence;
  }
  if (fence !== "") {
    return isClosingFence(trimmed, fence) ? "" : fence;
  }
  if (trimmed.slice(marker.length).trim() === "") {
    err(r, ln, "code fence has no language tag");
  }
  return marker;
}

function checkMaintainerDocs() {
  for (const file of firstPartyMarkdownFiles.filter(isMaintainerDoc)) {
    const r = repoRel(file);
    const lines = readFileSync(file, "utf8").split("\n");
    let fence = "";
    for (let i = 0; i < lines.length; i++) {
      checkDashes(r, i + 1, lines[i]);
      fence = nextFence(r, i + 1, lines[i].trim(), fence);
    }
    if (fence !== "") {
      err(r, lines.length, "code fence is never closed");
    }
  }
}

function checkAgentDocsSync() {
  const agents = readFileSync(join(REPO, "AGENTS.md"), "utf8");
  const claude = readFileSync(join(REPO, "CLAUDE.md"), "utf8");
  if (agents !== claude) {
    err("AGENTS.md", 1, "AGENTS.md and CLAUDE.md must stay in sync");
  }
}

// ---- checked examples and SDK truth guards --------------------------------
const REQUEST_EXAMPLE_REQUIRED_FIELDS = {
  "requests/create-project.json": ["organization_id", "name"],
  "requests/create-api-key.json": ["name", "scopes"],
  "requests/create-http-job.json": [
    "name",
    "slug",
    "dispatch_mode",
    "endpoint_url",
  ],
  "requests/create-worker-job.json": [
    "name",
    "slug",
    "dispatch_mode",
    "queue_name",
  ],
  "requests/trigger-run.json": ["payload"],
  "requests/create-webhook-subscription.json": ["webhook_url", "event_types"],
  "requests/create-event-source.json": ["name", "signature_algorithm"],
  "requests/send-event.json": ["source", "payload"],
  "requests/bulk-replay.json": ["run_ids", "from"],
  "requests/create-pipeline-cost-gate.json": ["name", "slug", "steps"],
};
const TASK_GUIDE_FILES = [
  "guides/dashboard.mdx",
  "guides/project-setup.mdx",
  "guides/inspect-runs.mdx",
  "guides/webhooks-and-events.mdx",
  "guides/troubleshooting-runs-queued.mdx",
  "guides/troubleshooting-run-failed.mdx",
  "guides/troubleshooting-private-worker.mdx",
  "guides/troubleshooting-webhooks.mdx",
  "guides/troubleshooting-event-triggers.mdx",
  "guides/troubleshooting-self-host-health.mdx",
];

function allDocsText() {
  return files.map((file) => readFileSync(file, "utf8")).join("\n");
}

function checkExampleFixtures() {
  const docsText = allDocsText();
  for (const file of exampleJSONFiles) {
    const exampleRel = relative(EXAMPLES, file);
    const repoPath = repoRel(file);
    let parsed;
    try {
      parsed = JSON.parse(readFileSync(file, "utf8"));
    } catch (parseErr) {
      err(repoPath, 1, `invalid JSON example: ${parseErr.message}`);
      continue;
    }

    if (!docsText.includes(repoPath)) {
      err(repoPath, 1, "example fixture is not referenced by any docs page");
    }

    if ("project_id" in parsed) {
      err(
        repoPath,
        1,
        "a request does not name its project, the caller has it"
      );
    }

    const required = REQUEST_EXAMPLE_REQUIRED_FIELDS[exampleRel] ?? [];
    for (const field of required) {
      if (!(field in parsed)) {
        err(repoPath, 1, `example fixture missing field '${field}'`);
      }
    }
  }

  for (const expected of Object.keys(REQUEST_EXAMPLE_REQUIRED_FIELDS)) {
    const expectedPath = join(EXAMPLES, expected);
    if (!existsSync(expectedPath)) {
      err(repoRel(expectedPath), 1, "expected request example is missing");
    }
  }
}

function checkTaskRouteCoverage() {
  const requiredRoutes = [
    ["POST", "/v2/projects", "guides/project-setup.mdx"],
    ["POST", "/v2/api-keys", "guides/project-setup.mdx"],
    ["POST", "/v2/jobs", "guides/production-job.mdx"],
    ["POST", "/v2/jobs/{job_id}/trigger", "guides/production-job.mdx"],
    ["GET", "/v2/runs/{run_id}", "guides/inspect-runs.mdx"],
    ["GET", "/v2/runs/{run_id}/events", "guides/inspect-runs.mdx"],
    ["GET", "/v2/runs/{run_id}/outputs", "guides/inspect-runs.mdx"],
    ["GET", "/v2/runs/{run_id}/checkpoints", "guides/inspect-runs.mdx"],
    ["POST", "/v2/runs/{run_id}/replay", "guides/inspect-runs.mdx"],
    ["POST", "/v2/webhook-subscriptions", "guides/webhooks-and-events.mdx"],
    [
      "POST",
      "/v2/webhook-subscriptions/test",
      "guides/webhooks-and-events.mdx",
    ],
    ["POST", "/v2/event-sources", "guides/webhooks-and-events.mdx"],
    ["POST", "/v2/event-triggers", "guides/webhooks-and-events.mdx"],
    ["POST", "/v2/events", "guides/webhooks-and-events.mdx"],
    ["GET", "/v2/waits", "guides/wait-for-events.mdx"],
  ];

  for (const [method, route, file] of requiredRoutes) {
    if (!methodExists(method, route)) {
      err(file, 1, `required task route is not registered: ${method} ${route}`);
      continue;
    }
    const text = readFileSync(join(DOCS, file), "utf8");
    const docsRoute = route
      .replace("{job_id}", "$STRAIT_JOB_ID")
      .replace("{run_id}", "$STRAIT_RUN_ID");
    if (!(text.includes(route) || text.includes(docsRoute))) {
      err(file, 1, `missing task route example '${method} ${route}'`);
    }
  }
}

// Strait has one SDK, for TypeScript. A page that tells a reader to install another one is wrong.
const OTHER_SDK_PHRASES = [
  "pip install strait",
  "go get github.com/strait-dev",
  "github.com/strait-dev/strait-go",
  "strait-dev/strait-python",
  "strait-dev/strait-ruby",
  "strait-dev/strait-rust",
  "gem install strait",
  'gem "strait"',
  "cargo add strait",
];

function checkSDKTruthClaims() {
  for (const file of files) {
    const text = readFileSync(file, "utf8");
    for (const phrase of OTHER_SDK_PHRASES) {
      if (text.includes(phrase)) {
        err(
          rel(file),
          lineOf(text, phrase),
          `'${phrase}': TypeScript has the only SDK, link to /sdks/other-languages`
        );
      }
    }
  }
  const typescript = readFileSync(join(DOCS, "sdks/typescript.mdx"), "utf8");
  if (typescript.includes("full API coverage")) {
    err(
      "sdks/typescript.mdx",
      lineOf(typescript, "full API coverage"),
      "unverified SDK completeness claim"
    );
  }
}

function checkTaskGuideShape() {
  for (const file of TASK_GUIDE_FILES) {
    const text = readFileSync(join(DOCS, file), "utf8");
    const checks = [
      ["## Prerequisites", "missing prerequisites section"],
      ["## Failure Cases", "missing failure cases section"],
      ["## Next", "missing next links section"],
      ["Expected result:", "missing expected result"],
    ];
    for (const [needle, message] of checks) {
      if (!text.includes(needle)) {
        err(file, 1, message);
      }
    }
    if (!NUMBERED_TASK_HEADING_RE.test(text)) {
      err(file, 1, "missing numbered task steps");
    }
  }
}

function checkTypeScriptSnippet(file, tsTranspiler) {
  if (!tsTranspiler) {
    return;
  }
  try {
    tsTranspiler.transformSync(readFileSync(file, "utf8"));
  } catch (syntaxErr) {
    err(
      repoRel(file),
      1,
      `TypeScript snippet syntax error: ${syntaxErr.message}`
    );
  }
}

function checkPythonSnippet(file) {
  const result = spawnSync(
    "python3",
    [
      "-B",
      "-c",
      "import ast, pathlib, sys; ast.parse(pathlib.Path(sys.argv[1]).read_text(), filename=sys.argv[1])",
      file,
    ],
    { encoding: "utf8" }
  );
  if (result.status !== 0) {
    err(
      repoRel(file),
      1,
      `Python snippet syntax error: ${result.stderr.trim()}`
    );
  }
}

function checkGoSnippet(file) {
  const result = spawnSync("gofmt", ["-l", file], { encoding: "utf8" });
  if (result.status !== 0) {
    err(repoRel(file), 1, `Go snippet syntax error: ${result.stderr.trim()}`);
  } else if (result.stdout.trim() !== "") {
    err(repoRel(file), 1, "Go snippet is not gofmt-formatted");
  }
}

function checkSnippetExamples() {
  const tsTranspiler =
    globalThis.Bun &&
    new globalThis.Bun.Transpiler({
      loader: "ts",
    });
  for (const file of snippetFiles) {
    const extension = extname(file);
    if (extension === ".ts") {
      checkTypeScriptSnippet(file, tsTranspiler);
      continue;
    }
    if (extension === ".py") {
      checkPythonSnippet(file);
      continue;
    }
    if (extension === ".go") {
      checkGoSnippet(file);
    }
  }
}

// ---- source-backed truth checks -------------------------------------------
function lineOf(text, needle) {
  const idx = text.indexOf(needle);
  if (idx === -1) {
    return 1;
  }
  return text.slice(0, idx).split("\n").length;
}

function stripTrailingPunctuation(path) {
  return path.replace(/[.,;:]+$/g, "");
}

// A path parameter in a page has the name that the route has, or a value.
function pathPattern(path) {
  const segments = path.split("/").map((segment) => {
    const escaped = segment.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    return segment.startsWith("{") ? `(?:${escaped}|[^/{]+)` : escaped;
  });
  return new RegExp(`^${segments.join("/")}$`);
}

const OPENAPI_METHODS = ["get", "post", "put", "patch", "delete"];
const knownRoutes = OPENAPI_PATHS.flatMap(([path, item]) =>
  OPENAPI_METHODS.filter((method) => method in item).map(
    (method) => `${method.toUpperCase()} ${path}`
  )
).map((route) => {
  const [method, path] = route.split(" ");
  return { method, pattern: pathPattern(path) };
});

function methodExists(method, path) {
  const cleanPath = stripTrailingPunctuation(path.split("?")[0]);
  return knownRoutes.some(
    (route) => route.method === method && route.pattern.test(cleanPath)
  );
}

function curlMethod(command) {
  const explicit = CURL_METHOD_RE.exec(command)?.[1];
  return explicit ?? (CURL_BODY_RE.test(command) ? "POST" : "GET");
}

function checkDocumentedHttpMethods() {
  for (const p of files) {
    const text = readFileSync(p, "utf8");
    const r = rel(p);
    for (const match of text.matchAll(DOC_HTTP_URL_RE)) {
      const [, method, path] = match;
      if (!methodExists(method, path)) {
        err(r, lineOf(text, match[0]), `unknown API route '${method} ${path}'`);
      }
    }
    for (const match of text.matchAll(CURL_COMMAND_RE)) {
      const path = CURL_URL_RE.exec(match[0])?.[1];
      const method = curlMethod(match[0]);
      if (path && !methodExists(method, path)) {
        err(r, lineOf(text, match[0]), `unknown API route '${method} ${path}'`);
      }
    }
  }
}

// ---- paths and words of v1 -------------------------------------------------
const OLD_WORDS = [
  [/(?<!worker|workflow)\/v1\b/, "a path of v1: the API is under /v2"],
  [/\bsdk\/v1\b/, "a path of v1: run calls are under /v2/sdk/runs/{run_id}"],
  [/\bdlq\b|bulk-dlq/i, "'dlq': write 'dead letter'"],
  [/dead[ -]letter queue/i, "a dead letter is a status, there is no queue"],
  [/(?<![\w/-])compensat/i, "'compensation': write 'undo'"],
  [/\bsagas?\b/i, "'saga': write 'undo'"],
  [
    /\brestart(?:s|ed|ing)?\s+(?:of\s+)?(?:a|an|the|one|this|that|your|failed)\s+(?:\w+\s+)?runs?\b/i,
    "a run is replayed, not restarted",
  ],
  [/\bexecution[_ ]modes?\b/i, "'execution mode': write 'dispatch mode'"],
  [
    /\b(?:invalid_run_state|undo_state|workflow_run\.version_held)\b/,
    "renamed: invalid_run_status, undo_status, run.version_held",
  ],
  [/x-sdk-token/i, "the run token is in X-Run-Token"],
  [/[?&]project_id=/, "a query does not name the project, the caller has it"],
  [/X-Actor-Id/i, "no header names a person, a person has a token"],
];

// Pages that keep the old words.
//
// The generated field tables come from the OpenAPI document, so they have the
// paths of v1 until it is generated from the v2 server. Take them out of this
// list then.
const OLD_WORD_FILES = new Set([
  "api-reference/generated-fields.mdx",
  // The table comes from the help texts of the metrics in apps/strait. Take it
  // out of this list when they have the words of v2.
  "operations/metrics.mdx",
  // Notes about releases that are out.
  "development/performance-reliability-0-1-6.mdx",
  "development/system-benchmark.mdx",
]);

// Lines that name an old word on purpose.
const OLD_WORD_LINES = [
  ["concepts/clickhouse-analytics.mdx", "`execution_mode` of `run_analytics`"],
  ["concepts/clickhouse-analytics.mdx", "RENAME COLUMN dispatch_mode TO"],
  // The server writes this text in the error of a run.
  ["configuration/environment-variables.mdx", "`dlq overflow`"],
  // The API version of a Kubernetes Deployment.
  ["guides/sdk-integration.mdx", "apiVersion: apps/v1"],
];

function checkOldWords() {
  const checked = [
    ...files,
    ...exampleJSONFiles,
    ...snippetFiles,
    join(REPO, "SELFHOST.md"),
  ].filter((file) => !OLD_WORD_FILES.has(rel(file)));
  for (const file of checked) {
    const r = file.startsWith(DOCS) ? rel(file) : repoRel(file);
    for (const [i, line] of readFileSync(file, "utf8").split("\n").entries()) {
      const allowed = OLD_WORD_LINES.some(
        ([name, text]) => name === r && line.includes(text)
      );
      if (allowed) {
        continue;
      }
      for (const [pattern, message] of OLD_WORDS) {
        const found = pattern.exec(line);
        if (found) {
          err(r, i + 1, `'${found[0]}': ${message}`);
        }
      }
    }
  }
}

function checkEnvCoverage() {
  const envVars = new Set();
  for (const match of CONFIG_GO.matchAll(ENV_TAG_RE)) {
    envVars.add(match[1]);
  }
  const envDocsFile = "configuration/environment-variables.mdx";
  const envDocsText = readFileSync(join(DOCS, envDocsFile), "utf8");
  const envExampleFile = ".env.example";
  const envExampleText = readFileSync(join(REPO, envExampleFile), "utf8");

  for (const envVar of [...envVars].sort()) {
    if (!envDocsText.includes(`\`${envVar}\``)) {
      err(envDocsFile, 1, `missing documented env var '${envVar}'`);
    }
    if (!envExampleText.includes(envVar)) {
      err(envExampleFile, 1, `missing example env var '${envVar}'`);
    }
  }
}

function stringConstMap() {
  const constants = new Map();
  for (const match of DOMAIN_TYPES_GO.matchAll(GO_STRING_CONST_RE)) {
    constants.set(match[1], match[2]);
  }
  return constants;
}

const domainConstants = stringConstMap();

function tableCodeValues(text) {
  const values = new Set();
  for (const cell of parseTableRows(text).keys()) {
    const m = CODE_TABLE_VALUE_RE.exec(cell);
    if (m) {
      values.add(m[1]);
    }
  }
  return values;
}

function sectionText(text, startHeading, endHeading) {
  const start = text.indexOf(startHeading);
  if (start === -1) {
    return text;
  }
  const end = text.indexOf(endHeading, start + startHeading.length);
  return text.slice(start, end === -1 ? undefined : end);
}

function checkRunStateDocs() {
  const file = "concepts/runs.mdx";
  const text = readFileSync(join(DOCS, file), "utf8");
  const documented = tableCodeValues(
    sectionText(text, "## Run Statuses", "### Timeouts")
  );
  const source = new Set(
    [...RUN_STATE_GO.matchAll(/RunStateName = "([a-z_]+)"/g)].map(
      (match) => match[1]
    )
  );
  for (const status of documented) {
    if (!source.has(status)) {
      err(
        file,
        lineOf(text, `\`${status}\``),
        `unknown run status '${status}'`
      );
    }
  }
  for (const status of [...source].sort()) {
    if (!documented.has(status)) {
      err(file, 1, `missing run status '${status}'`);
    }
  }
}

const RUN_STATE_NAME_RE = /RunStateName = "([a-z_]+)"/g;
// The names that the server of an earlier version still lists. The pages have
// only the names of v2: `undefined` drops a name that nothing is sent for.
const EARLIER_EVENTS = new Map([
  ["pipeline.completed", undefined],
  ["pipeline.failed", undefined],
  ["workflow_run.version_held", "run.version_held"],
]);
const OTHER_EVENTS_RE = /others := \[\]string\{([^}]*)\}/;

// Mirrors domain.SubscribableWebhookEventTypes: one event per run state, then
// the constants in its others list.
function validWebhookEvents() {
  const events = new Set();
  for (const match of RUN_STATE_GO.matchAll(RUN_STATE_NAME_RE)) {
    events.add(`run.${match[1]}`);
  }
  const others = OTHER_EVENTS_RE.exec(DOMAIN_EVENT_NAMES_GO);
  if (!others) {
    err(
      "scripts/lint-docs.mjs",
      1,
      "cannot read the others list of SubscribableWebhookEventTypes"
    );
  }
  for (const name of others?.[1].split(",") ?? []) {
    const listed = domainConstants.get(name.trim());
    const value = EARLIER_EVENTS.has(listed)
      ? EARLIER_EVENTS.get(listed)
      : listed;
    if (value) {
      events.add(value);
    }
  }
  return events;
}

function checkWebhookEventDocs() {
  const file = "concepts/webhook-subscriptions.mdx";
  const text = readFileSync(join(DOCS, file), "utf8");
  const documented = tableCodeValues(text);
  const source = validWebhookEvents();
  for (const event of documented) {
    if (event.includes(".") && !source.has(event)) {
      err(
        file,
        lineOf(text, `\`${event}\``),
        `unknown webhook event '${event}'`
      );
    }
  }
  for (const event of [...source].sort()) {
    if (!documented.has(event)) {
      err(file, 1, `missing webhook event '${event}'`);
    }
  }
}

checkDocumentedHttpMethods();
checkOldWords();
checkEnvCoverage();
checkRunStateDocs();
checkWebhookEventDocs();
checkFirstPartyMarkdownLinks();
checkReadmeCommands();
checkMaintainerDocs();
checkAgentDocsSync();
checkExampleFixtures();
checkTaskRouteCoverage();
checkSDKTruthClaims();
checkTaskGuideShape();
checkSnippetExamples();

// ---- report ----------------------------------------------------------------
if (errors.length === 0) {
  console.log(
    `docs-lint: ${files.length} mdx files, ${firstPartyMarkdownFiles.length} markdown files, ${exampleJSONFiles.length} request examples, and ${snippetFiles.length} snippets checked, no problems found`
  );
  process.exit(0);
}
errors.sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line);
for (const e of errors) {
  console.error(`${e.file}:${e.line}  ${e.msg}`);
}
console.error(
  `\ndocs-lint: ${errors.length} problem(s) in ${files.length} mdx files, ${firstPartyMarkdownFiles.length} markdown files, ${exampleJSONFiles.length} request examples, and ${snippetFiles.length} snippets`
);
process.exit(1);
