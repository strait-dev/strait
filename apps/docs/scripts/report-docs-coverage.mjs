#!/usr/bin/env node

import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const DOCS = join(dirname(fileURLToPath(import.meta.url)), "..");
const API_DIR = join(DOCS, "api-reference");
const CONCEPT_DIR = join(DOCS, "concepts");
const GUIDES_DIR = join(DOCS, "guides");
const MDX_EXTENSION_RE = /\.mdx$/;
const WHITESPACE_RE = /\s+/;
const OPENAPI = JSON.parse(readFileSync(join(API_DIR, "openapi.json"), "utf8"));

function walk(dir, extension, out = []) {
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    const st = statSync(p);
    if (st.isDirectory()) {
      walk(p, extension, out);
    } else if (name.endsWith(extension)) {
      out.push(p);
    }
  }
  return out;
}

const VERSION_RE = /^\/v\d+|^\/sdk\/v\d+/;
const GROUPS = [
  ["jobs", ["/jobs"]],
  ["runs", ["/runs", "/dead-letters"]],
  ["webhooks", ["/webhooks", "/webhook-subscriptions", "/webhook-deliveries"]],
  ["event-sources", ["/event-sources", "/event-triggers", "/events"]],
  ["projects", ["/projects", "/settings"]],
  ["admin-ops", ["/instance", "/health"]],
  ["workflows", ["/workflows"]],
  ["workers", ["/workers"]],
];

function routeGroup(path) {
  const route = path.replace(VERSION_RE, "");
  const group = GROUPS.find(([, prefixes]) =>
    prefixes.some((prefix) => route.startsWith(prefix))
  );
  return group?.[0] ?? "";
}

function collectRoutes() {
  return Object.entries(OPENAPI.paths).flatMap(([path, operations]) =>
    Object.entries(operations).map(([method, operation]) => ({
      id: operation.operationId,
      method: method.toUpperCase(),
      path,
      group: routeGroup(path),
    }))
  );
}

function mdxText(files) {
  return files.map((file) => readFileSync(file, "utf8")).join("\n");
}

const mdxFiles = walk(DOCS, ".mdx");
const apiText = mdxText(walk(API_DIR, ".mdx"));
const guideFiles = walk(GUIDES_DIR, ".mdx");
const routes = collectRoutes();
const documentedCuratedGroups = new Set(
  walk(API_DIR, ".mdx").map((file) =>
    relative(API_DIR, file).replace(MDX_EXTENSION_RE, "")
  )
);
const undocumentedRouteGroups = [
  ...new Set(
    routes
      .filter(
        (route) => route.group && !documentedCuratedGroups.has(route.group)
      )
      .map((route) => route.group)
  ),
].sort();
const routesNotMentionedInCuratedApi = routes
  .filter((route) => route.group)
  .filter((route) => !apiText.includes(`${route.method} ${route.path}`))
  .map((route) => `${route.method} ${route.path}`);
const guidesWithoutExamples = guideFiles
  .filter((file) => !readFileSync(file, "utf8").includes("```"))
  .map((file) => relative(DOCS, file));
const conceptPagesNotLinkedFromGuides = walk(CONCEPT_DIR, ".mdx")
  .map((file) => relative(DOCS, file).replace(MDX_EXTENSION_RE, ""))
  .filter((route) => !mdxText(guideFiles).includes(`/${route}`));
const thinPages = mdxFiles
  .map((file) => ({
    file: relative(DOCS, file),
    words: readFileSync(file, "utf8").split(WHITESPACE_RE).filter(Boolean)
      .length,
  }))
  .filter((entry) => entry.words < 120)
  .map((entry) => `${entry.file} (${entry.words} words)`);

const report = {
  counts: {
    mdxPages: mdxFiles.length,
    guides: guideFiles.length,
    concepts: walk(CONCEPT_DIR, ".mdx").length,
    apiRoutes: routes.length,
  },
  undocumentedRouteGroups,
  routesNotMentionedInCuratedApi,
  guidesWithoutExamples,
  conceptPagesNotLinkedFromGuides,
  thinPages,
};

console.log(JSON.stringify(report, null, 2));
