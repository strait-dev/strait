// @vitest-environment node
import type { Pool } from "pg";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { publicId } from "@/lib/public-id";
import { runDataMigrations } from "../data-migrations";

const PASSKEYS = "2026-12-20-passkeys-of-unverified-emails";
const PASSKEY_DELETE =
  /^DELETE FROM passkey USING "user"\s+WHERE passkey\."userId" = "user"\.id AND "user"\."emailVerified" = false$/;

/** A database that only remembers which migrations it recorded. */
const database = ({
  failOn,
  projectIds = [],
}: {
  failOn?: string;
  projectIds?: string[];
} = {}) => {
  const recorded = new Set<string>();
  const sent: string[] = [];
  const updates: { sql: string; values: unknown[] }[] = [];
  const query = (text: string, values: string[] = []) => {
    const sql = text.trim();
    sent.push(sql);
    if (failOn && sql.startsWith(failOn)) {
      return Promise.reject(new Error("refused"));
    }
    if (sql.includes("to_regclass('project')")) {
      return Promise.resolve({ rows: [{ exists: true }] });
    }
    if (sql.startsWith("SELECT DISTINCT")) {
      return Promise.resolve({ rows: projectIds.map((id) => ({ id })) });
    }
    if (sql.startsWith("UPDATE")) {
      updates.push({ sql, values });
      return Promise.resolve({ rows: [], rowCount: 1 });
    }
    if (sql.includes("to_regclass")) {
      return Promise.resolve({ rows: [{ exists: recorded.size > 0 }] });
    }
    if (sql.startsWith("SELECT id")) {
      return Promise.resolve({ rows: [...recorded].map((id) => ({ id })) });
    }
    if (sql.startsWith("INSERT INTO dashboard_data_migration")) {
      const isNew = !recorded.has(values[0]);
      recorded.add(values[0]);
      return Promise.resolve({ rowCount: isNew ? 1 : 0 });
    }
    return Promise.resolve({ rows: [], rowCount: 0 });
  };
  const release = vi.fn();
  const connect = () => Promise.resolve({ query, release });
  return {
    pool: { query, connect } as unknown as Pool,
    sent,
    updates,
    release,
  };
};

const deletes = (sent: string[]) =>
  sent.filter((sql) => sql.startsWith("DELETE"));

describe("the data migrations", () => {
  const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
  beforeEach(() => log.mockClear());

  it("delete the passkeys of unverified emails once", async () => {
    const { pool, sent, release } = database();
    await runDataMigrations(pool, { dryRun: false });
    await runDataMigrations(pool, { dryRun: false });

    expect(deletes(sent)).toEqual([expect.stringMatching(PASSKEY_DELETE)]);
    expect(sent.at(0)).toBe("BEGIN");
    expect(sent.at(-1)).toBe("COMMIT");
    expect(release).toHaveBeenCalledTimes(2);
  });

  it("give the stored project ids their prefix, and leave any other text", async () => {
    const { pool, updates } = database({
      projectIds: [
        "0190c7b2-0000-7000-8000-00000000beef",
        "prj_01kcx4rz91fgz8m42z5tdptgd7",
        "2f9a2c0e-5a43-4c1c-9b1e-2f6b7d0c9a11",
        "project-1",
      ],
    });
    await runDataMigrations(pool, { dryRun: false });

    expect(updates.map(({ sql }) => sql.split(" ")[1])).toEqual([
      "project",
      '"user"',
    ]);
    for (const { values } of updates) {
      expect(values).toEqual([
        ["0190c7b2-0000-7000-8000-00000000beef"],
        [publicId("prj", "0190c7b2-0000-7000-8000-00000000beef")],
      ]);
    }
  });

  it("are undone together when one fails", async () => {
    const { pool, sent, release } = database({ failOn: "DELETE" });
    await expect(runDataMigrations(pool, { dryRun: false })).rejects.toThrow(
      "refused"
    );

    expect(sent.at(-1)).toBe("ROLLBACK");
    expect(sent).not.toContain("COMMIT");
    expect(release).toHaveBeenCalledOnce();
  });

  it("are only named in a dry run, until they are done", async () => {
    const { pool, sent } = database();
    await runDataMigrations(pool, { dryRun: true });
    expect(log).toHaveBeenCalledWith(`Data migration to run: ${PASSKEYS}`);
    expect(sent.every((sql) => sql.startsWith("SELECT"))).toBe(true);

    await runDataMigrations(pool, { dryRun: false });
    log.mockClear();
    await runDataMigrations(pool, { dryRun: true });
    expect(log).not.toHaveBeenCalled();
  });
});
