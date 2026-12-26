#!/usr/bin/env bun
// Refuses a breaking change of an OpenAPI file: a change after which a client that was
// right before gets a refusal, or an answer it cannot read. Each openapi*.json of
// api-reference/ is compared with the file of the same name in openapi-baseline/.
//
//   bun scripts/check-openapi-breaking.mjs           compare
//   bun scripts/check-openapi-breaking.mjs --write   save the files as the new baseline
//
// What counts as a break is in breakingChanges and the functions it calls. README.md says
// how to take a wanted break into the baseline.

import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPTS = dirname(fileURLToPath(import.meta.url));
const SPECS = join(SCRIPTS, "..", "api-reference");
const BASELINES = join(SCRIPTS, "openapi-baseline");
// Not .json, so that the formatter leaves the generated file as it is.
const BASELINE_SUFFIX = ".baseline";
const SPEC_NAME = /^(instance-)?openapi.*\.json$/;
const ERROR_STATUS = /^[45]/;

const METHODS = [
  "get",
  "put",
  "post",
  "delete",
  "options",
  "head",
  "patch",
  "trace",
];
// The direction of a schema: what a client sends, or what it gets.
const REQUEST = "request";
const ANSWER = "answer";
const PERMISSION = "x-strait-permission";

// Keywords that only describe. `properties` and the other maps have names as keys, so a
// field called "title" stays.
const TEXT_KEYWORDS = new Set([
  "description",
  "summary",
  "title",
  "example",
  "examples",
  "externalDocs",
  "tags",
  "$comment",
]);
const MAPS = new Set([
  "properties",
  "patternProperties",
  "schemas",
  "parameters",
  "headers",
  "responses",
  "paths",
  "content",
  "requestBodies",
  "securitySchemes",
]);

/** The parts of a document that the check reads, without the texts. */
export function contractOf(value, isMap = false) {
  if (Array.isArray(value)) {
    return value.map((item) => contractOf(item));
  }
  if (value === null || typeof value !== "object") {
    return value;
  }
  return Object.fromEntries(
    Object.entries(value)
      .filter(([key]) => isMap || !TEXT_KEYWORDS.has(key))
      .map(([key, item]) => [
        key,
        // The values of an enum, a const or a default are data.
        ["enum", "const", "default", PERMISSION].includes(key) && !isMap
          ? item
          : contractOf(item, !isMap && MAPS.has(key)),
      ])
  );
}

/**
 * Every change from one document to the next that can break a client, as sentences.
 * A schema that many operations share is reported once, by its name.
 */
export function breakingChanges(before, after) {
  const found = [];
  const comparison = {
    before,
    after,
    seen: new Set(),
    report: (where, what) => found.push(`${where}: ${what}`),
  };
  const movedTo = new Map(
    operationsOf(after).map(({ name, operation }) => [
      operation.operationId,
      name,
    ])
  );
  for (const { name, path, method, operation } of operationsOf(before)) {
    const next = after.paths?.[path]?.[method];
    if (next) {
      compareOperation(
        comparison,
        name,
        withShared(before, path, operation),
        withShared(after, path, next)
      );
    } else {
      const moved = operation.operationId && movedTo.get(operation.operationId);
      comparison.report(
        name,
        moved ? `is now ${moved}` : "the operation is gone"
      );
    }
  }
  return [...new Set(found)];
}

function operationsOf(document) {
  return Object.entries(document.paths ?? {}).flatMap(([path, item]) =>
    METHODS.filter((method) => item[method]).map((method) => ({
      name: `${method.toUpperCase()} ${path}`,
      path,
      method,
      operation: item[method],
    }))
  );
}

/** The operation with the parameters of its path and the security of the document. */
function withShared(document, path, operation) {
  const parameters = new Map(
    [
      ...(document.paths[path].parameters ?? []),
      ...(operation.parameters ?? []),
    ]
      .map((parameter) => resolve(document, parameter).value)
      .map((parameter) => [parameterKey(parameter), parameter])
  );
  return {
    ...operation,
    parameters,
    security: operation.security ?? document.security ?? [],
  };
}

const parameterKey = ({ in: place, name }) =>
  `${place} parameter ${place === "header" ? name.toLowerCase() : name}`;

function compareOperation(comparison, name, before, after) {
  const { report } = comparison;
  if (before.operationId !== after.operationId) {
    report(
      name,
      `the operation id ${before.operationId} is now ${after.operationId}`
    );
  }
  compareParameters(comparison, name, before.parameters, after.parameters);
  compareBody(comparison, name, before.requestBody, after.requestBody);
  compareAnswers(comparison, name, before.responses, after.responses);

  const lost = lostCaller(
    before.security.map((schemes) => Object.keys(schemes)),
    after.security.map((schemes) => Object.keys(schemes))
  );
  if (lost) {
    report(name, `signing in with ${lost} is no longer enough`);
  }
  comparePermission(report, name, before[PERMISSION], after[PERMISSION]);
}

function compareParameters(comparison, name, before, after) {
  const { report } = comparison;
  for (const [key, old] of before) {
    const now = after.get(key);
    if (!now) {
      report(name, `the ${key} is gone`);
      continue;
    }
    if (now.required && !old.required) {
      report(name, `the ${key} is now required`);
    }
    if (styleOf(old) !== styleOf(now)) {
      report(name, `the ${key} is now written in another way`);
    }
    compareSchema(
      comparison,
      `${name}, ${key}`,
      old.schema,
      now.schema,
      REQUEST
    );
  }
  for (const [key, now] of after) {
    if (now.required && !before.has(key)) {
      report(name, `the new ${key} is required`);
    }
  }
}

/** How a list is written in a parameter, with the defaults of OpenAPI. */
function styleOf({ in: place, style, explode }) {
  const form = place === "query" || place === "cookie";
  const used = style ?? (form ? "form" : "simple");
  return `${used} ${explode ?? used === "form"}`;
}

function compareBody(comparison, name, oldBody, newBody) {
  const { report } = comparison;
  const before = resolve(comparison.before, oldBody).value;
  const after = resolve(comparison.after, newBody).value;
  if (!after) {
    if (before) {
      report(name, "the request body is gone");
    }
    return;
  }
  if (after.required && !before?.required) {
    report(name, "the request body is now required");
  }
  if (before) {
    compareContent(comparison, `${name}, request`, before, after, REQUEST);
  }
}

function compareAnswers(comparison, name, before = {}, after = {}) {
  const { report } = comparison;
  for (const [status, oldAnswer] of Object.entries(before)) {
    if (!after[status]) {
      report(name, `the status ${status} is gone`);
      continue;
    }
    const old = resolve(comparison.before, oldAnswer).value;
    const now = resolve(comparison.after, after[status]).value;
    const where = `${name}, answer ${status}`;
    compareContent(comparison, where, old, now, ANSWER);
    const headers = new Set(
      Object.keys(now.headers ?? {}).map((header) => header.toLowerCase())
    );
    for (const header of Object.keys(old.headers ?? {})) {
      if (!headers.has(header.toLowerCase())) {
        report(where, `the header ${header} is gone`);
      }
    }
  }
  // A client knows the good answers by their status. A new error is no break: clients
  // treat a 4xx they do not know as a 400.
  for (const status of Object.keys(after)) {
    if (!(before[status] || isError(status))) {
      report(name, `the status ${status} is new`);
    }
  }
}

const isError = (status) => ERROR_STATUS.test(status) || status === "default";

function compareContent(comparison, where, before, after, direction) {
  for (const [type, old] of Object.entries(before.content ?? {})) {
    const now = after.content?.[type];
    if (now) {
      compareSchema(comparison, where, old.schema, now.schema, direction);
    } else {
      comparison.report(where, `the content type ${type} is gone`);
    }
  }
}

/**
 * Compares who may call. A permission is a list of ways in, each the set of what a caller
 * must have, and each way of before must still be enough.
 */
function comparePermission(report, name, before, after) {
  if (!before) {
    return;
  }
  if (!after) {
    report(name, "no longer says which permission it needs");
    return;
  }
  // A rule in words, such as that of a run token, cannot be compared: a person reads it.
  if (before.none && after.none && before.none !== after.none) {
    report(name, `the rule "${before.none}" is now "${after.none}"`);
    return;
  }
  const lost = lostCaller(waysIn(before), waysIn(after));
  if (lost) {
    report(name, `asks for more: ${lost} is no longer enough`);
  }
}

function waysIn({ all, any, or, internal_secret: secret }) {
  const ways = [];
  if (all) {
    ways.push(all);
  }
  for (const permission of any ?? []) {
    ways.push([permission]);
  }
  if (or) {
    ways.push([or]);
  }
  if (secret) {
    ways.push(["the internal secret"]);
  }
  return ways;
}

/** The first way in of before that no way of after accepts. No way at all is open to all. */
function lostCaller(before, after) {
  const open = (ways) => (ways.length > 0 ? ways : [[]]);
  const lost = open(before).find(
    (has) =>
      !open(after).some((needs) => needs.every((one) => has.includes(one)))
  );
  return lost && (lost.join(" and ") || "no credential");
}

/** Follows $ref. `name` is the last one, for a schema that has a name. */
function resolve(document, value) {
  let name;
  let current = value;
  while (current?.$ref) {
    const steps = current.$ref.replace("#/", "").split("/");
    name = steps.at(-1);
    current = steps.reduce(
      (node, step) => node?.[step.replaceAll("~1", "/").replaceAll("~0", "~")],
      document
    );
    if (!current) {
      throw new Error(`cannot follow ${value.$ref}`);
    }
  }
  return { name, value: current };
}

function compareSchema(comparison, where, oldSchema, newSchema, direction) {
  const old = resolve(comparison.before, oldSchema ?? {});
  const now = resolve(comparison.after, newSchema ?? {});
  let place = where;
  if (old.name && now.name) {
    // Once for each pair: schemas are shared, and one can hold itself.
    const pair = `${direction} ${old.name} ${now.name}`;
    if (comparison.seen.has(pair)) {
      return;
    }
    comparison.seen.add(pair);
    place = `${old.name} in ${direction === REQUEST ? "a request" : "an answer"} (${where})`;
  }
  const before = merged(comparison.before, old.value);
  const after = merged(comparison.after, now.value);
  const choices = [before, after].map((schema) => schema.oneOf ?? schema.anyOf);
  if (choices[0] || choices[1]) {
    compareChoices(
      comparison,
      place,
      choices[0] ?? [before],
      choices[1] ?? [after],
      direction
    );
    return;
  }
  compareTypes(comparison, place, before, after, direction);
  compareValues(comparison, place, before, after, direction);
  if (direction === REQUEST) {
    compareLimits(comparison, place, before, after);
  }
  compareFields(comparison, place, before, after, direction);
  if (before.items && after.items) {
    compareSchema(
      comparison,
      `${place}, each item`,
      before.items,
      after.items,
      direction
    );
  }
}

/** A schema with the parts of its allOf in it. */
function merged(document, schema) {
  if (!schema.allOf) {
    return schema;
  }
  const { allOf, ...rest } = schema;
  const whole = {};
  const properties = {};
  const required = [];
  for (const part of [...allOf, rest]) {
    const one = merged(document, resolve(document, part).value);
    Object.assign(whole, one);
    Object.assign(properties, one.properties);
    required.push(...(one.required ?? []));
  }
  return { ...whole, properties, required };
}

/** What could be sent must still fit a choice, and what can come must fit one of before. */
function compareChoices(comparison, where, before, after, direction) {
  const fits = (old, now) => {
    let fit = true;
    // Pairs of its own: one that breaks in this try must not count as compared elsewhere.
    // They start with those of the try around it, so that a schema which holds itself ends.
    const trying = new Set(comparison.trying);
    compareSchema(
      {
        ...comparison,
        seen: trying,
        trying,
        report: () => {
          fit = false;
        },
      },
      where,
      old,
      now,
      direction
    );
    return fit;
  };
  if (direction === REQUEST) {
    if (!before.every((old) => after.some((now) => fits(old, now)))) {
      comparison.report(where, "a choice is gone or takes less");
    }
  } else if (!after.every((now) => before.some((old) => fits(old, now)))) {
    comparison.report(where, "a choice is new or gives something else");
  }
}

/** The types a value may have. Undefined is every type. */
function typesOf(schema) {
  if (schema.type) {
    return [schema.type].flat();
  }
  return schema.properties ? ["object"] : undefined;
}

/** Whether every value of the types in `some` is one of the types in `all`. */
function within(some, all) {
  return (
    !all ||
    (some?.every(
      (type) =>
        all.includes(type) || (type === "integer" && all.includes("number"))
    ) ??
      false)
  );
}

function compareTypes({ report }, where, before, after, direction) {
  const old = typesOf(before);
  const now = typesOf(after);
  const fits = direction === REQUEST ? within(old, now) : within(now, old);
  if (!fits) {
    report(where, `the type ${text(old)} is now ${text(now)}`);
  }
  const { format } = before;
  // A client may send any text where there was no format, and relies on one it was told.
  const changed =
    direction === REQUEST
      ? after.format && after.format !== format
      : format && after.format !== format;
  if (changed) {
    report(
      where,
      `the format ${format ?? "(none)"} is now ${after.format ?? "(none)"}`
    );
  }
}

const text = (types) => types?.join(" or ") ?? "(any)";

function compareValues({ report }, where, before, after, direction) {
  const old = valuesOf(before);
  const now = valuesOf(after);
  if (direction === REQUEST && now) {
    if (!old) {
      report(where, "takes only a list of values now");
      return;
    }
    for (const value of old.filter((one) => !now.includes(one))) {
      report(where, `the value ${value} is gone`);
    }
  }
  if (direction === ANSWER && old && !now) {
    report(where, "can be a value that is in no list now");
  }
}

function valuesOf(schema) {
  const values = "const" in schema ? [schema.const] : schema.enum;
  return values?.map((value) => JSON.stringify(value));
}

// The lowest limits, each with what holds when it is not set.
const LOWEST = {
  minimum: Number.NEGATIVE_INFINITY,
  exclusiveMinimum: Number.NEGATIVE_INFINITY,
  minLength: 0,
  minItems: 0,
  minProperties: 0,
};
const HIGHEST = [
  "maximum",
  "exclusiveMaximum",
  "maxLength",
  "maxItems",
  "maxProperties",
];

function compareLimits({ report }, where, before, after) {
  for (const [limit, unset] of Object.entries(LOWEST)) {
    if (after[limit] > (before[limit] ?? unset)) {
      report(
        where,
        `${limit} ${before[limit] ?? "(none)"} is now ${after[limit]}`
      );
    }
  }
  for (const limit of HIGHEST) {
    if (after[limit] < (before[limit] ?? Number.POSITIVE_INFINITY)) {
      report(
        where,
        `${limit} ${before[limit] ?? "(none)"} is now ${after[limit]}`
      );
    }
  }
  for (const rule of ["pattern", "multipleOf"]) {
    if (after[rule] !== undefined && after[rule] !== before[rule]) {
      report(
        where,
        `${rule} ${before[rule] ?? "(none)"} is now ${after[rule]}`
      );
    }
  }
  if (after.uniqueItems && !before.uniqueItems) {
    report(where, "takes no item twice now");
  }
}

function compareFields(comparison, where, before, after, direction) {
  const { report } = comparison;
  const old = fieldsOf(before, direction);
  const now = fieldsOf(after, direction);
  for (const [field, schema] of Object.entries(old.fields)) {
    if (!now.fields[field]) {
      report(where, `the field ${field} is gone`);
      continue;
    }
    if (
      direction === REQUEST &&
      now.required.has(field) &&
      !old.required.has(field)
    ) {
      report(where, `the field ${field} is now required`);
    }
    if (
      direction === ANSWER &&
      old.required.has(field) &&
      !now.required.has(field)
    ) {
      report(where, `the field ${field} can be missing now`);
    }
    compareSchema(
      comparison,
      `${where}, field ${field}`,
      schema,
      now.fields[field],
      direction
    );
  }
  if (direction === REQUEST) {
    for (const field of now.required) {
      if (!old.fields[field]) {
        report(where, `the new field ${field} is required`);
      }
    }
  }
  compareOtherFields(comparison, where, before, after, direction);
}

/** The fields of one direction: an answer alone has the read only ones. */
function fieldsOf({ properties = {}, required = [] }, direction) {
  const other = direction === REQUEST ? "readOnly" : "writeOnly";
  const fields = Object.fromEntries(
    Object.entries(properties).filter(([, schema]) => !schema[other])
  );
  return {
    fields,
    required: new Set(required.filter((field) => !properties[field]?.[other])),
  };
}

/** Fields without a name in the schema, such as the keys of a map. */
function compareOtherFields(comparison, where, before, after, direction) {
  const old = before.additionalProperties ?? true;
  const now = after.additionalProperties ?? true;
  if (direction === REQUEST && old !== false && now === false) {
    comparison.report(where, "takes no other fields now");
  }
  if (direction === ANSWER && typeof old === "object" && now === false) {
    comparison.report(where, "has no other fields now");
  }
  if (old === false || now === false || (old === true && now === true)) {
    return;
  }
  compareSchema(
    comparison,
    `${where}, each value`,
    old === true ? {} : old,
    now === true ? {} : now,
    direction
  );
}

const readJSON = (path) => JSON.parse(readFileSync(path, "utf8"));

const namesIn = (dir, matches) =>
  existsSync(dir) ? readdirSync(dir).filter(matches).sort() : [];

/** Compares every file with its baseline. `ok` is false when one breaks a client. */
export function check(specs, baselines) {
  const lines = [];
  let ok = true;
  const saved = namesIn(baselines, (name) =>
    name.endsWith(BASELINE_SUFFIX)
  ).map((name) => name.slice(0, -BASELINE_SUFFIX.length));
  const current = namesIn(specs, (name) => SPEC_NAME.test(name));
  for (const name of new Set([...current, ...saved])) {
    if (!saved.includes(name)) {
      lines.push(
        `${name}: NOT CHECKED, it has no baseline yet. Save one with: bun run openapi:baseline`
      );
      continue;
    }
    if (!current.includes(name)) {
      ok = false;
      lines.push(`${name}: the file is gone, and its baseline is still there`);
      continue;
    }
    const before = readJSON(join(baselines, name + BASELINE_SUFFIX));
    const after = contractOf(readJSON(join(specs, name)));
    const breaks = breakingChanges(before, after);
    if (breaks.length > 0) {
      ok = false;
      lines.push(
        `${name}: ${breaks.length} change(s) that break a client`,
        ...breaks.map((line) => `  ${line}`)
      );
      continue;
    }
    // What breaks on the way back was added.
    const added = breakingChanges(after, before).length;
    lines.push(
      added > 0
        ? `${name}: no breaking change. ${added} addition(s) are not protected yet: add them with bun run openapi:baseline`
        : `${name}: no breaking change`
    );
  }
  return { ok, lines };
}

/** Saves the files as the baseline, and says which breaks that takes in. */
export function save(specs, baselines) {
  const { lines } = check(specs, baselines);
  mkdirSync(baselines, { recursive: true });
  for (const name of namesIn(baselines, (one) =>
    one.endsWith(BASELINE_SUFFIX)
  )) {
    rmSync(join(baselines, name));
  }
  for (const name of namesIn(specs, (one) => SPEC_NAME.test(one))) {
    const contract = contractOf(readJSON(join(specs, name)));
    writeFileSync(
      join(baselines, name + BASELINE_SUFFIX),
      `${JSON.stringify(contract, null, 1)}\n`
    );
    lines.push(`${name}: saved as the baseline`);
  }
  return lines;
}

if (import.meta.main) {
  if (process.argv.includes("--write")) {
    console.log(save(SPECS, BASELINES).join("\n"));
  } else {
    const { ok, lines } = check(SPECS, BASELINES);
    console.log(lines.map((line) => `openapi-breaking: ${line}`).join("\n"));
    if (!ok) {
      console.log(
        "\nKeep what clients use, or take a wanted break into the baseline: see apps/docs/README.md, Breaking changes."
      );
      process.exitCode = 1;
    }
  }
}
