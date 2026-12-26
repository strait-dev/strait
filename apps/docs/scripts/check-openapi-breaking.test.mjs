// REST-159: an addition to the OpenAPI file passes, and each kind of break is refused.
import { afterEach, expect, test } from "bun:test";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  breakingChanges,
  check,
  contractOf,
  save,
} from "./check-openapi-breaking.mjs";

const PERMISSION = "x-strait-permission";

/** A small API with one of each thing the check compares. */
const api = () => ({
  openapi: "3.1.0",
  paths: {
    "/v2/jobs/{job_id}": {
      get: {
        operationId: "get-job",
        summary: "Get a job",
        parameters: [
          {
            in: "path",
            name: "job_id",
            required: true,
            schema: { type: "string" },
          },
          {
            in: "query",
            name: "fields",
            explode: false,
            schema: { type: "array", items: { type: "string" } },
          },
        ],
        responses: {
          200: {
            description: "OK",
            headers: { ETag: { schema: { type: "string" } } },
            content: {
              "application/json": {
                schema: { $ref: "#/components/schemas/Job" },
              },
            },
          },
          404: { description: "Not Found" },
        },
        security: [{ bearerAuth: [] }],
        [PERMISSION]: { any: ["jobs:read", "jobs:write"] },
      },
    },
    "/v2/jobs": {
      post: {
        operationId: "create-job",
        requestBody: {
          content: {
            "application/json": {
              schema: { $ref: "#/components/schemas/CreateJob" },
            },
          },
        },
        responses: { 201: { description: "Created" } },
        security: [{ bearerAuth: [] }],
        [PERMISSION]: { all: ["jobs:write"] },
      },
    },
  },
  components: {
    schemas: {
      Job: {
        type: "object",
        required: ["id"],
        properties: {
          id: { type: "string" },
          status: { type: "string", enum: ["active", "paused"] },
          attempts: { type: "integer" },
          created_at: { type: "string", format: "date-time" },
          labels: {
            type: "object",
            additionalProperties: { type: "string" },
          },
          parent: { $ref: "#/components/schemas/Job" },
          target: {
            oneOf: [
              { type: "object", properties: { url: { type: "string" } } },
              { $ref: "#/components/schemas/Job" },
            ],
          },
        },
      },
      CreateJob: {
        type: "object",
        required: ["name"],
        properties: {
          name: { type: "string", maxLength: 100 },
          mode: { type: "string", enum: ["http", "worker"] },
          timeout: { type: "integer", minimum: 1, maximum: 60 },
          tags: { type: "array", items: { type: "string" } },
          note: { type: ["string", "null"] },
          when: {
            oneOf: [{ type: "string" }, { type: "integer", minimum: 0 }],
          },
          made_by: { type: "string", readOnly: true },
        },
      },
    },
  },
});

const drop = Reflect.deleteProperty;
const getJob = (doc) => doc.paths["/v2/jobs/{job_id}"].get;
const createJob = (doc) => doc.paths["/v2/jobs"].post;
const job = (doc) => doc.components.schemas.Job;
const request = (doc) => doc.components.schemas.CreateJob;

function changesOf(change) {
  const after = api();
  change(after);
  return breakingChanges(contractOf(api()), contractOf(after));
}

// The name of a kind of break, the change, and what the sentence must hold.
const BREAKS = [
  [
    "a removed path",
    (doc) => {
      drop(doc.paths, "/v2/jobs");
    },
    "POST /v2/jobs: the operation is gone",
  ],
  [
    "a renamed path",
    (doc) => {
      doc.paths["/v2/tasks"] = doc.paths["/v2/jobs"];
      drop(doc.paths, "/v2/jobs");
    },
    "POST /v2/jobs: is now POST /v2/tasks",
  ],
  [
    "another method",
    (doc) => {
      doc.paths["/v2/jobs"] = { put: createJob(doc) };
    },
    "POST /v2/jobs: is now PUT /v2/jobs",
  ],
  [
    "a renamed operation id",
    (doc) => {
      getJob(doc).operationId = "read-job";
    },
    "the operation id get-job is now read-job",
  ],
  [
    "a removed field of an answer",
    (doc) => {
      drop(job(doc).properties, "attempts");
    },
    "the field attempts is gone",
  ],
  [
    "a field of an answer with another type",
    (doc) => {
      job(doc).properties.attempts.type = "string";
    },
    "the type integer is now string",
  ],
  [
    "a field of an answer that can be null",
    (doc) => {
      job(doc).properties.id.type = ["string", "null"];
    },
    "the type string is now string or null",
  ],
  [
    "a field of an answer that can be missing",
    (doc) => {
      job(doc).required = [];
    },
    "the field id can be missing now",
  ],
  [
    "another format in an answer",
    (doc) => {
      job(doc).properties.created_at.format = "date";
    },
    "the format date-time is now date",
  ],
  [
    "another type of the values of a map",
    (doc) => {
      job(doc).properties.labels.additionalProperties.type = "integer";
    },
    "each value: the type string is now integer",
  ],
  [
    "a new choice in an answer",
    (doc) => {
      job(doc).properties.target.oneOf.push({ type: "integer" });
    },
    "a choice is new",
  ],
  [
    "a removed field of a request",
    (doc) => {
      drop(request(doc).properties, "tags");
    },
    "the field tags is gone",
  ],
  [
    "a field of a request that became read only",
    (doc) => {
      request(doc).properties.tags.readOnly = true;
    },
    "the field tags is gone",
  ],
  [
    "a removed enum value of a request",
    (doc) => {
      request(doc).properties.mode.enum = ["http"];
    },
    'the value "worker" is gone',
  ],
  [
    "a new list of values in a request",
    (doc) => {
      request(doc).properties.name.enum = ["a"];
    },
    "takes only a list of values now",
  ],
  [
    "a new required field of a request",
    (doc) => {
      request(doc).properties.queue = { type: "string" };
      request(doc).required.push("queue");
    },
    "the new field queue is required",
  ],
  [
    "a field of a request that became required",
    (doc) => {
      request(doc).required.push("mode");
    },
    "the field mode is now required",
  ],
  [
    "a narrower type of a request",
    (doc) => {
      request(doc).properties.note.type = "string";
    },
    "the type string or null is now string",
  ],
  [
    "a narrower type of the items of a request",
    (doc) => {
      request(doc).properties.tags.items.type = "integer";
    },
    "each item: the type string is now integer",
  ],
  [
    "a new format of a request",
    (doc) => {
      request(doc).properties.name.format = "uuid";
    },
    "the format (none) is now uuid",
  ],
  [
    "a lower maximum",
    (doc) => {
      request(doc).properties.timeout.maximum = 30;
    },
    "maximum 60 is now 30",
  ],
  [
    "a higher minimum",
    (doc) => {
      request(doc).properties.timeout.minimum = 5;
    },
    "minimum 1 is now 5",
  ],
  [
    "a new limit",
    (doc) => {
      request(doc).properties.tags.maxItems = 10;
    },
    "maxItems (none) is now 10",
  ],
  [
    "a new pattern",
    (doc) => {
      request(doc).properties.name.pattern = "^[a-z]+$";
    },
    "pattern (none) is now ^[a-z]+$",
  ],
  [
    "a request that takes no other fields",
    (doc) => {
      request(doc).additionalProperties = false;
    },
    "takes no other fields now",
  ],
  [
    "a removed choice of a request",
    (doc) => {
      request(doc).properties.when.oneOf.pop();
    },
    "a choice is gone",
  ],
  [
    "a request body that became required",
    (doc) => {
      createJob(doc).requestBody.required = true;
    },
    "the request body is now required",
  ],
  [
    "a removed request body",
    (doc) => {
      drop(createJob(doc), "requestBody");
    },
    "the request body is gone",
  ],
  [
    "another content type",
    (doc) => {
      const { content } = createJob(doc).requestBody;
      createJob(doc).requestBody.content = {
        "text/plain": content["application/json"],
      };
    },
    "the content type application/json is gone",
  ],
  [
    "a removed parameter",
    (doc) => {
      getJob(doc).parameters.pop();
    },
    "the query parameter fields is gone",
  ],
  [
    "a parameter that became required",
    (doc) => {
      getJob(doc).parameters[1].required = true;
    },
    "the query parameter fields is now required",
  ],
  [
    "a new required parameter",
    (doc) => {
      getJob(doc).parameters.push({
        in: "header",
        name: "X-Project-Id",
        required: true,
        schema: { type: "string" },
      });
    },
    "the new header parameter x-project-id is required",
  ],
  [
    "a list parameter written in another way",
    (doc) => {
      getJob(doc).parameters[1].explode = true;
    },
    "is now written in another way",
  ],
  [
    "a narrower type of a parameter",
    (doc) => {
      getJob(doc).parameters[0].schema.type = "integer";
    },
    "path parameter job_id: the type string is now integer",
  ],
  [
    "a changed status",
    (doc) => {
      createJob(doc).responses = { 200: { description: "OK" } };
    },
    "the status 201 is gone",
  ],
  [
    "a changed status of an error",
    (doc) => {
      const { responses } = getJob(doc);
      responses[410] = responses[404];
      drop(responses, 404);
    },
    "the status 404 is gone",
  ],
  [
    "a second good status",
    (doc) => {
      createJob(doc).responses[202] = { description: "Accepted" };
    },
    "the status 202 is new",
  ],
  [
    "a removed header of an answer",
    (doc) => {
      getJob(doc).responses[200].headers = {};
    },
    "the header ETag is gone",
  ],
  [
    "another permission",
    (doc) => {
      createJob(doc)[PERMISSION] = { all: ["jobs:admin"] };
    },
    "asks for more: jobs:write is no longer enough",
  ],
  [
    "one more permission",
    (doc) => {
      createJob(doc)[PERMISSION] = { all: ["jobs:write", "jobs:read"] };
    },
    "asks for more: jobs:write is no longer enough",
  ],
  [
    "one of two permissions less",
    (doc) => {
      getJob(doc)[PERMISSION] = { any: ["jobs:read"] };
    },
    "asks for more: jobs:write is no longer enough",
  ],
  [
    "the internal secret in place of a permission",
    (doc) => {
      createJob(doc)[PERMISSION] = { internal_secret: true };
    },
    "asks for more: jobs:write is no longer enough",
  ],
  [
    "a permission that is no longer written down",
    (doc) => {
      drop(createJob(doc), PERMISSION);
    },
    "no longer says which permission it needs",
  ],
  [
    "another way to sign in",
    (doc) => {
      getJob(doc).security = [{ internalSecret: [] }];
    },
    "signing in with bearerAuth is no longer enough",
  ],
];

for (const [name, change, sentence] of BREAKS) {
  test(`REST-159 refuses ${name}`, () => {
    expect(changesOf(change).join("\n")).toContain(sentence);
  });
}

const ADDITIONS = [
  [
    "a new path",
    (doc) => {
      doc.paths["/v2/runs"] = { get: getJob(doc) };
    },
  ],
  [
    "new texts and examples",
    (doc) => {
      getJob(doc).summary = "Read one job";
      job(doc).properties.id.description = "The id";
      job(doc).properties.id.examples = ["job_1"];
    },
  ],
  [
    "a new field of an answer",
    (doc) => {
      job(doc).properties.slug = { type: "string" };
      job(doc).required.push("slug");
    },
  ],
  [
    "a new value in an answer",
    (doc) => {
      job(doc).properties.status.enum.push("archived");
    },
  ],
  [
    "new optional fields and parameters",
    (doc) => {
      request(doc).properties.queue = { type: "string" };
      getJob(doc).parameters.push({
        in: "query",
        name: "expand",
        schema: { type: "string" },
      });
    },
  ],
  [
    "a request that takes more",
    (doc) => {
      const { name, mode, timeout, when } = request(doc).properties;
      name.maxLength = 200;
      mode.enum.push("grpc");
      timeout.type = "number";
      timeout.maximum = undefined;
      when.oneOf.push({ type: "null" });
      request(doc).required = [];
    },
  ],
  [
    "a new error status",
    (doc) => {
      getJob(doc).responses[429] = { description: "Too Many Requests" };
    },
  ],
  [
    "a permission that asks for less",
    (doc) => {
      createJob(doc)[PERMISSION] = { any: ["jobs:write", "jobs:deploy"] };
      getJob(doc)[PERMISSION] = { none: "Anyone may ask." };
    },
  ],
  [
    "a schema with another name",
    (doc) => {
      doc.components.schemas.NewJob = request(doc);
      createJob(doc).requestBody.content["application/json"].schema.$ref =
        "#/components/schemas/NewJob";
    },
  ],
  [
    "a schema split with allOf",
    (doc) => {
      const { name, ...properties } = request(doc).properties;
      doc.components.schemas.CreateJob = {
        allOf: [
          { type: "object", required: ["name"], properties: { name } },
          { properties },
        ],
      };
    },
  ],
];

for (const [name, change] of ADDITIONS) {
  test(`REST-159 passes ${name}`, () => {
    expect(changesOf(change)).toEqual([]);
  });
}

test("REST-159 names a rule in words that changed, for a person to read", () => {
  const before = api();
  getJob(before)[PERMISSION] = { none: "Anyone may ask." };
  const after = structuredClone(before);
  getJob(after)[PERMISSION] = { none: "Only an owner." };
  expect(breakingChanges(before, after)).toEqual([
    'GET /v2/jobs/{job_id}: the rule "Anyone may ask." is now "Only an owner."',
  ]);
});

test("REST-159 reports a shared schema once", () => {
  const before = api();
  before.paths["/v2/copies"] = { get: getJob(before) };
  const after = structuredClone(before);
  drop(job(after).properties, "attempts");
  const lines = breakingChanges(before, after).filter((line) =>
    line.endsWith("the field attempts is gone")
  );
  expect(lines).toEqual([
    "Job in an answer (GET /v2/jobs/{job_id}, answer 200): the field attempts is gone",
  ]);
});

test("a field that has the name of a keyword stays in the contract", () => {
  const schema = {
    description: "text",
    properties: { description: { type: "string", description: "text" } },
  };
  expect(contractOf(schema)).toEqual({
    properties: { description: { type: "string" } },
  });
});

const folders = [];
afterEach(() => {
  for (const folder of folders.splice(0)) {
    rmSync(folder, { recursive: true });
  }
});

function folder() {
  const made = mkdtempSync(join(tmpdir(), "openapi-"));
  folders.push(made);
  return made;
}

test("the files: no baseline passes with a note, then each file is held to its own", () => {
  const specs = folder();
  const baselines = join(folder(), "baseline");
  const write = (name, doc) =>
    writeFileSync(join(specs, name), JSON.stringify(doc));
  write("openapi.json", api());
  write("openapi-instance.json", api());

  const first = check(specs, baselines);
  expect(first.ok).toBe(true);
  expect(first.lines.join("\n")).toContain(
    "openapi.json: NOT CHECKED, it has no baseline yet"
  );
  expect(first.lines.join("\n")).toContain(
    "openapi-instance.json: NOT CHECKED"
  );
  expect(existsSync(baselines)).toBe(false);

  save(specs, baselines);
  expect(check(specs, baselines)).toEqual({
    ok: true,
    lines: [
      "openapi-instance.json: no breaking change",
      "openapi.json: no breaking change",
    ],
  });

  const added = api();
  added.paths["/v2/runs"] = { get: getJob(added) };
  write("openapi.json", added);
  expect(check(specs, baselines).ok).toBe(true);
  expect(check(specs, baselines).lines[1]).toContain(
    "1 addition(s) are not protected yet"
  );

  const broken = api();
  drop(broken.paths, "/v2/jobs");
  write("openapi-instance.json", broken);
  const refused = check(specs, baselines);
  expect(refused.ok).toBe(false);
  expect(refused.lines).toContain("  POST /v2/jobs: the operation is gone");

  // A wanted break: the new baseline takes it in, and the output still names it.
  expect(save(specs, baselines)).toContain(
    "  POST /v2/jobs: the operation is gone"
  );
  expect(check(specs, baselines).ok).toBe(true);
  expect(
    readFileSync(join(baselines, "openapi-instance.json.baseline"), "utf8")
  ).not.toContain("create-job");

  rmSync(join(specs, "openapi-instance.json"));
  expect(check(specs, baselines).ok).toBe(false);
  save(specs, baselines);
  expect(check(specs, baselines).ok).toBe(true);
});
