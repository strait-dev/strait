/**
 * Sends every organization's member list to the Strait API. Run it once for
 * organizations that existed before membership was synced, or to repair drift.
 *
 * Needs AUTH_DATABASE_URL and the Strait API settings of the dashboard.
 */
import pg from "pg";
import { syncOrganizationMembers } from "../src/lib/strait-access.server";

if (!process.env.AUTH_DATABASE_URL) {
  throw new Error("AUTH_DATABASE_URL is required");
}

const pool = new pg.Pool({ connectionString: process.env.AUTH_DATABASE_URL });
let failed = 0;
try {
  const organizations = await pool.query<{ id: string }>(
    "SELECT id FROM organization ORDER BY id"
  );
  for (const { id } of organizations.rows) {
    try {
      await syncOrganizationMembers(pool, id);
    } catch (error) {
      failed += 1;
      console.error(`organization ${id}:`, error);
    }
  }
  console.log(
    `synced ${organizations.rows.length - failed} of ${organizations.rows.length} organizations`
  );
} finally {
  await pool.end();
}
process.exitCode = failed > 0 ? 1 : 0;
