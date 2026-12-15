import { apiPath, apiRequest } from "@/lib/api-client.server";

export type ProjectMemberRole = {
  user_id: string;
  role_id: string;
};

type ProjectRole = {
  permissions: string[] | null;
};

type RoleWithLineageResponse = {
  role?: ProjectRole;
  lineage?: ProjectRole[];
};

type PaginatedResponse<T> = {
  data: T[];
  has_more?: boolean;
  next_cursor?: string;
};

function hasScope(permissions: string[] | null | undefined, scope: string) {
  return (
    permissions?.includes("*") === true || permissions?.includes(scope) === true
  );
}

export function roleResponseHasScope(
  response: ProjectRole | RoleWithLineageResponse,
  scope: string
): boolean {
  if ("permissions" in response) {
    return hasScope(response.permissions, scope);
  }

  if (response.role || response.lineage) {
    return (
      hasScope(response.role?.permissions, scope) ||
      response.lineage?.some((role) => hasScope(role.permissions, scope)) ===
        true
    );
  }

  return false;
}

function roleResponsePermissions(
  response: ProjectRole | RoleWithLineageResponse
): string[] {
  if ("permissions" in response) {
    return response.permissions ?? [];
  }

  return [
    ...(response.role?.permissions ?? []),
    ...(response.lineage ?? []).flatMap((role) => role.permissions ?? []),
  ];
}

export async function findProjectMembership(
  projectId: string,
  userId: string,
  cursor?: string
): Promise<ProjectMemberRole | undefined> {
  const members = await apiRequest<PaginatedResponse<ProjectMemberRole>>(
    "/v1/members",
    {
      params: {
        limit: 100,
        ...(cursor ? { cursor } : {}),
      },
      projectId,
    }
  );
  const membership = members.data.find((member) => member.user_id === userId);

  if (membership || members.has_more !== true || !members.next_cursor) {
    return membership;
  }

  return await findProjectMembership(projectId, userId, members.next_cursor);
}

async function fetchRole(
  projectId: string,
  roleId: string
): Promise<ProjectRole | RoleWithLineageResponse> {
  return await apiRequest<ProjectRole | RoleWithLineageResponse>(
    apiPath`/v1/roles/${roleId}`,
    {
      params: { include_lineage: true },
      projectId,
    }
  );
}

export async function projectRoleHasScope(
  projectId: string,
  userId: string,
  scope: string
): Promise<boolean> {
  const membership = await findProjectMembership(projectId, userId);
  if (!membership?.role_id) {
    return false;
  }

  const roleResponse = await fetchRole(projectId, membership.role_id);
  return roleResponseHasScope(roleResponse, scope);
}

export async function projectPermissions(
  projectId: string,
  userId: string
): Promise<string[] | null> {
  const membership = await findProjectMembership(projectId, userId);
  if (!membership?.role_id) {
    return null;
  }

  const roleResponse = await fetchRole(projectId, membership.role_id);
  return [...new Set(roleResponsePermissions(roleResponse))];
}
