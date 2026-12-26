import { createServerFn } from "@tanstack/react-start";
import z from "zod/v4";
import type { Project } from "@/hooks/api/types";
import { getAuthPool } from "@/lib/auth.server";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { publicId, storedProjectIds } from "@/lib/public-id";
import { authMiddleware } from "@/middlewares/auth";
import { requireProjectMembership } from "@/middlewares/project-role";
import {
  getOrganizationRole,
  requireOrgAccess,
} from "@/middlewares/require-access";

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
  .validator(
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

    // The Go service owns the project id and slug, so it is created first. It
    // makes the person an admin of the project in the same transaction.
    const created = await runWithSentryReport(
      apiEffect("POST", "/v2/projects", {
        body: {
          organization_id: data.organizationId,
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
        publicId("prj", created.id),
        data.organizationId,
        data.name,
        created.slug,
        data.description ?? "",
        context.user.id,
      ]
    );

    return result.rows[0];
  });

/** Rename a project. Its slug and its id stay. */
export const renameProjectServerFn = createServerFn({ method: "POST" })
  .validator((data: { projectId: string; name: string }) =>
    z
      .object({ projectId: z.string().min(1), name: z.string().trim().min(2) })
      .parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    const activeOrgId = (context as Record<string, unknown>)
      .activeOrganizationId as string | undefined;
    await requireProjectMembership(
      context.user.id,
      data.projectId,
      activeOrgId
    );
    const projectId = publicId("prj", data.projectId);
    // The API checks the permission, so the copy here changes only after it.
    await runWithSentryReport(
      apiEffect("PATCH", "/v2/projects/{project_id}", {
        path: { project_id: projectId },
        projectId,
        body: { name: data.name },
      })
    );
    await getAuthPool().query(
      "UPDATE project SET name = $1, updated_at = NOW() WHERE id = ANY($2)",
      [data.name, storedProjectIds(projectId)]
    );
  });

/** List projects for an organization. */
export const listProjectsServerFn = createServerFn({ method: "GET" })
  .validator((data: { organizationId: string }) =>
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

    return result.rows.map((project) => ({
      ...project,
      id: publicId("prj", project.id),
    }));
  });

/** Set the active project for the current user. */
export const setActiveProjectServerFn = createServerFn({ method: "POST" })
  .validator((data: { projectId: string }) =>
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
      [publicId("prj", data.projectId), context.user.id]
    );
    return { success: true };
  });
