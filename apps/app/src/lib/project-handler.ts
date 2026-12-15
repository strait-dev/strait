import { createServerFn } from "@tanstack/react-start";
import z from "zod/v4";
import type { Project } from "@/hooks/api/types";
import { getAuthPool } from "@/lib/auth.server";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { ensureProjectAdminRole } from "@/lib/project-roles.server";
import { authMiddleware } from "@/middlewares/auth";
import {
  getOrganizationRole,
  requireOrgAccess,
} from "@/middlewares/require-access";
import { requireProjectMembership } from "@/middlewares/require-project-scope";

/**
 * Ensures the project table exists in the auth database.
 * Called lazily on first project operation.
 */
let tableEnsured = false;
export async function ensureProjectTable(pool: {
  query: (sql: string) => Promise<unknown>;
}) {
  if (tableEnsured) {
    return;
  }
  await pool.query(`
    CREATE TABLE IF NOT EXISTS project (
      id TEXT PRIMARY KEY DEFAULT gen_random_uuid()::text,
      organization_id TEXT NOT NULL REFERENCES organization(id) ON DELETE CASCADE,
      name TEXT NOT NULL,
      slug TEXT NOT NULL,
      description TEXT DEFAULT '',
      created_by TEXT NOT NULL REFERENCES "user"(id),
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      UNIQUE(organization_id, slug)
    )
  `);
  tableEnsured = true;
}

/** Create a new project under an organization. */
export const createProjectServerFn = createServerFn({ method: "POST" })
  .inputValidator(
    (data: { organizationId: string; name: string; description?: string }) =>
      z
        .object({
          organizationId: z.string().min(1),
          name: z.string().min(2),
          description: z.string().optional(),
        })
        .parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const orgRole = await getOrganizationRole(
      context.user.id,
      data.organizationId
    );
    if (orgRole !== "owner" && orgRole !== "admin") {
      throw new Error("Forbidden");
    }
    const authPool = getAuthPool();
    await ensureProjectTable(authPool);

    // The Go service owns the project id and slug, so it is created first.
    const created = await runWithSentryReport(
      apiEffect<{ id: string; slug: string }>("/v1/projects", {
        method: "POST",
        body: {
          org_id: data.organizationId,
          name: data.name,
        },
      })
    );

    // A project deleted under the same slug comes back with its old id.
    const result = await authPool.query<Project>(
      `INSERT INTO project (id, organization_id, name, slug, description, created_by)
       VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (id) DO UPDATE SET
         name = EXCLUDED.name, description = EXCLUDED.description, updated_at = NOW()
       RETURNING id, organization_id, name, slug, description, created_by, created_at::text, updated_at::text`,
      [
        created.id,
        data.organizationId,
        data.name,
        created.slug,
        data.description ?? "",
        context.user.id,
      ]
    );

    await ensureProjectAdminRole({
      projectId: created.id,
      userId: context.user.id,
      orgRole,
    });

    return result.rows[0];
  });

/** List projects for an organization. */
export const listProjectsServerFn = createServerFn({ method: "GET" })
  .inputValidator((data: { organizationId: string }) =>
    z.object({ organizationId: z.string().min(1) }).parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const authPool = getAuthPool();
    await Promise.all([
      requireOrgAccess(context.user.id, data.organizationId),
      ensureProjectTable(authPool),
    ]);

    const result = await authPool.query<Project>(
      `SELECT id, organization_id, name, slug, description, created_by, created_at::text, updated_at::text
       FROM project
       WHERE organization_id = $1
       ORDER BY created_at ASC`,
      [data.organizationId]
    );

    return result.rows;
  });

/** Set the active project for the current user. */
export const setActiveProjectServerFn = createServerFn({ method: "POST" })
  .inputValidator((data: { projectId: string }) =>
    z.object({ projectId: z.string().min(1) }).parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const activeOrgId = (context as Record<string, unknown>)
      .activeOrganizationId as string | undefined;
    await requireProjectMembership(
      context.user.id,
      data.projectId,
      activeOrgId
    );

    await getAuthPool().query(
      `UPDATE "user" SET "activeProjectId" = $1 WHERE id = $2`,
      [data.projectId, context.user.id]
    );
    return { success: true };
  });
