#!/usr/bin/env bun
// Writes llms.txt (the short index) and llms-full.txt (every page with its
// description) from docs.json and the frontmatter of the pages. The repository
// root and the dashboard (apps/app/public) hold the same two files.
// With --check it writes nothing and fails when a file is out of date.

import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { YAML } from "bun";

const DOCS = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const REPO = resolve(DOCS, "../..");
const SITE = "https://docs.strait.dev";

// Groups that only the full index lists.
const FULL_ONLY = new Set([
  "Monitoring",
  "Operate Production",
  "Troubleshooting",
  "Use Cases and Tutorials",
  "Reference",
]);
// For contributors, not for users of Strait.
const LEFT_OUT = new Set(["Development"]);
// Tabs whose group names say nothing without the name of the tab.
const JOINED_TABS = new Map([
  ["SDKs", "TypeScript SDK"],
  ["API Reference", "REST API"],
  ["CLI", "CLI"],
]);

const INTRO = `# Strait

> Durable workflows for AI agents and humans. Strait is an open source durable execution engine that you host yourself. It saves each step of your code as it runs, so a run continues where it stopped after a crash, a restart or a deploy.

Strait is one Go binary with PostgreSQL and Redis. It never runs your code: it calls an HTTP endpoint of your app, or streams runs over gRPC to a worker that you connect.

It runs three kinds of work:

- Workflow: a durable function in your own code, with saved steps, sleeps and waits for events. Use it when the work has more than one step.
- Job: one piece of code with retries, a schedule and limits. Use it when the work has one step.
- Pipeline: a fixed graph of steps that you declare through the API, with branches and approvals.

Facts to rely on:

- A saved step does not run again. A step that was running during a crash can, so make its effects idempotent.
- The SDK is for TypeScript, \`@strait/ts\` on npm. Other languages use the REST API and the open protocols.
- \`strait dev\` starts a local server with no key and no account.
- Strait is self-hosted only. There is no hosted service.

Any page is also Markdown: add \`.md\` to its address.
`;

const LINKS = `## Source

- [Server, dashboard and docs](https://github.com/strait-dev/strait)
- [TypeScript SDK](https://github.com/strait-dev/strait-ts)
- [CLI](https://github.com/strait-dev/cli)
`;

function frontmatter(page) {
  const text = readFileSync(join(DOCS, `${page}.mdx`), "utf8");
  const { title, description } = YAML.parse(text.split("---\n")[1]);
  if (!(title && description)) {
    throw new Error(`${page}.mdx needs a title and a description`);
  }
  return { title, description };
}

function sections() {
  const config = JSON.parse(readFileSync(join(DOCS, "docs.json"), "utf8"));
  const found = [];
  for (const { tab, groups } of config.navigation.tabs) {
    const joined = JOINED_TABS.get(tab);
    if (joined) {
      // A nested group holds one page for each error code: its index is enough.
      const pages = groups
        .flatMap((group) => group.pages ?? [])
        .filter((page) => typeof page === "string");
      found.push({ name: joined, pages });
      continue;
    }
    for (const { group, pages } of groups) {
      if (!LEFT_OUT.has(group)) {
        found.push({ name: group, pages });
      }
    }
  }
  return found;
}

function render(full) {
  const parts = [INTRO];
  for (const { name, pages } of sections()) {
    if (!full && FULL_ONLY.has(name)) {
      continue;
    }
    const lines = pages.map((page) => {
      const { title, description } = frontmatter(page);
      const link = `- [${title}](${SITE}/${page})`;
      return full ? `${link}: ${description}` : link;
    });
    parts.push(`## ${name}\n\n${lines.join("\n")}\n`);
  }
  parts.push(LINKS);
  return parts.join("\n");
}

const check = process.argv.includes("--check");
let stale = false;
for (const [name, full] of [
  ["llms.txt", false],
  ["llms-full.txt", true],
]) {
  const text = render(full);
  for (const dir of ["", "apps/app/public"]) {
    const path = join(REPO, dir, name);
    if (!check) {
      writeFileSync(path, text);
    } else if (readFileSync(path, "utf8") !== text) {
      console.error(
        `${join(dir, name)} is out of date: run bun run generate:llms`
      );
      stale = true;
    }
  }
}
if (stale) {
  process.exit(1);
}
console.log(check ? "llms: files are current" : "llms: files are written");
