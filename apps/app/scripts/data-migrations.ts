/**
 * Changes to the rows of the dashboard database, each made once. Better Auth
 * migrates tables and columns only, so these run after it, from both migration
 * scripts. `dashboard_data_migration` records what was done.
 *
 * Add a new one at the end, and never change one that was released.
 */
import type { Pool, PoolClient } from "pg";
import { publicId } from "../src/lib/public-id";

/** Gives each project id that is a bare UUID its prefix, where it is stored. */
const prefixProjectIds = async (client: PoolClient): Promise<number> => {
  // The dashboard makes the table with the first project.
  const table = await client.query(
    "SELECT to_regclass('project') IS NOT NULL AS exists"
  );
  const stored = await client.query<{ id: string }>(
    `SELECT DISTINCT "activeProjectId" AS id FROM "user"
     WHERE "activeProjectId" IS NOT NULL
     ${table.rows[0]?.exists ? "UNION SELECT id FROM project" : ""}`
  );
  const renamed = stored.rows
    .map(({ id }) => ({ from: id, to: publicId("prj", id) }))
    .filter(({ from, to }) => from !== to);
  if (renamed.length === 0) {
    return 0;
  }
  const ids = [renamed.map(({ from }) => from), renamed.map(({ to }) => to)];
  let changed = 0;
  if (table.rows[0]?.exists) {
    const projects = await client.query(
      `UPDATE project SET id = renamed.after
       FROM unnest($1::text[], $2::text[]) AS renamed(before, after)
       WHERE project.id = renamed.before
         AND NOT EXISTS (SELECT 1 FROM project same WHERE same.id = renamed.after)`,
      ids
    );
    changed += projects.rowCount ?? 0;
  }
  const people = await client.query(
    `UPDATE "user" SET "activeProjectId" = renamed.after
     FROM unnest($1::text[], $2::text[]) AS renamed(before, after)
     WHERE "activeProjectId" = renamed.before`,
    ids
  );
  return changed + (people.rowCount ?? 0);
};

type DataMigration = {
  id: string;
  /** Makes the change, and answers how many rows it touched. */
  run: (client: PoolClient) => Promise<number>;
};

const DATA_MIGRATIONS: DataMigration[] = [
  {
    id: "2026-12-20-passkeys-of-unverified-emails",
    run: async (client) => {
      const deleted = await client.query(
        `DELETE FROM passkey USING "user"
         WHERE passkey."userId" = "user".id AND "user"."emailVerified" = false`
      );
      return deleted.rowCount ?? 0;
    },
  },
  { id: "2026-12-20-prefix-of-project-ids", run: prefixProjectIds },
];

const listDone = async (pool: Pool): Promise<Set<string>> => {
  const table = await pool.query(
    "SELECT to_regclass('dashboard_data_migration') IS NOT NULL AS exists"
  );
  if (!table.rows[0]?.exists) {
    return new Set();
  }
  const done = await pool.query<{ id: string }>(
    "SELECT id FROM dashboard_data_migration"
  );
  return new Set(done.rows.map(({ id }) => id));
};

/** Makes every change that this database does not have yet. */
export const runDataMigrations = async (
  pool: Pool,
  { dryRun }: { dryRun: boolean }
): Promise<void> => {
  if (dryRun) {
    const done = await listDone(pool);
    for (const { id } of DATA_MIGRATIONS) {
      if (!done.has(id)) {
        console.log(`Data migration to run: ${id}`);
      }
    }
    return;
  }

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // Two runs at once take turns, and the second finds the work done.
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtextextended('dashboard_data_migration', 0))"
    );
    await client.query(`
      CREATE TABLE IF NOT EXISTS dashboard_data_migration (
        id TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
      )
    `);
    for (const { id, run } of DATA_MIGRATIONS) {
      const recorded = await client.query(
        "INSERT INTO dashboard_data_migration (id) VALUES ($1) ON CONFLICT DO NOTHING",
        [id]
      );
      if (recorded.rowCount) {
        console.log(`Data migration ${id}: ${await run(client)} rows.`);
      }
    }
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
};
