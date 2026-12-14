/**
 * Project role bootstrap through the Strait API.
 *
 * The dashboard keeps user sessions and organization membership in the auth
 * database, while Strait owns project roles. These calls use the internal
 * secret only for checks the dashboard has already authorized as an
 * organization owner or admin, and the self-grant endpoint keeps its own
 * owner-only rule on the API side.
 */

const DEFAULT_API_BASE_URL = "http://localhost:8080";
const REQUEST_TIMEOUT_MS = 5000;

type ProjectRole = {
  id: string;
  name: string;
};

type ProjectMemberRole = {
  user_id: string;
  role_id: string;
};

type PaginatedResponse<T> = {
  data: T[];
  has_more?: boolean;
  next_cursor?: string;
};

type OrganizationRole = "owner" | "admin" | "member" | null;

function apiConfig(): { baseUrl: string; secret: string } {
  const secret = process.env.INTERNAL_SECRET;
  if (!secret) {
    throw new Error("INTERNAL_SECRET is not configured");
  }
  return {
    baseUrl: process.env.STRAIT_API_URL || DEFAULT_API_BASE_URL,
    secret,
  };
}

async function apiCall(
  method: "GET" | "POST",
  path: string,
  options: {
    projectId: string;
    actorId?: string;
    body?: unknown;
  }
): Promise<Response> {
  const { baseUrl, secret } = apiConfig();
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    "X-Internal-Secret": secret,
    "X-Project-Id": options.projectId,
  };
  if (options.actorId) {
    headers["X-Actor-Id"] = options.actorId;
  }

  return await fetch(`${baseUrl}${path}`, {
    method,
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
}

async function apiJSON<T>(
  method: "GET" | "POST",
  path: string,
  options: {
    projectId: string;
    actorId?: string;
    body?: unknown;
  }
): Promise<T> {
  const response = await apiCall(method, path, options);
  if (!response.ok) {
    throw new Error(
      `Strait ${method} ${path} failed with status ${response.status}`
    );
  }
  return (await response.json()) as T;
}

async function findProjectMembership(
  projectId: string,
  userId: string,
  cursor?: string
): Promise<ProjectMemberRole | undefined> {
  const params = new URLSearchParams({ limit: "100" });
  if (cursor) {
    params.set("cursor", cursor);
  }
  const members = await apiJSON<PaginatedResponse<ProjectMemberRole>>(
    "GET",
    `/v1/members?${params.toString()}`,
    { projectId }
  );
  const found = members.data.find((member) => member.user_id === userId);
  if (found || members.has_more !== true || !members.next_cursor) {
    return found;
  }
  return await findProjectMembership(projectId, userId, members.next_cursor);
}

async function findAdminRole(
  projectId: string,
  cursor?: string,
  pagesLeft = 20
): Promise<ProjectRole | undefined> {
  if (pagesLeft <= 0) {
    return undefined;
  }
  const params = new URLSearchParams({ limit: "100" });
  if (cursor) {
    params.set("cursor", cursor);
  }
  const roles = await apiJSON<PaginatedResponse<ProjectRole>>(
    "GET",
    `/v1/roles?${params.toString()}`,
    { projectId }
  );
  const admin = roles.data.find((role) => role.name === "admin");
  if (admin) {
    return admin;
  }
  if (roles.has_more !== true || !roles.next_cursor) {
    return undefined;
  }
  return await findAdminRole(projectId, roles.next_cursor, pagesLeft - 1);
}

export async function userHasProjectMembership(
  projectId: string,
  userId: string
): Promise<boolean> {
  const membership = await findProjectMembership(projectId, userId);
  return !!membership?.role_id;
}

export async function ensureProjectAdminRole(options: {
  projectId: string;
  userId: string;
  orgRole: OrganizationRole;
}): Promise<void> {
  if (options.orgRole !== "owner" && options.orgRole !== "admin") {
    throw new Error("Forbidden");
  }
  if (await userHasProjectMembership(options.projectId, options.userId)) {
    return;
  }

  const adminRole = await findAdminRole(options.projectId);
  if (!adminRole) {
    throw new Error("Project admin role not found");
  }

  if (options.orgRole === "owner") {
    await apiJSON<ProjectMemberRole>("POST", "/v1/members/self-grant", {
      projectId: options.projectId,
      actorId: options.userId,
      body: { role_id: adminRole.id },
    });
    return;
  }

  await apiJSON<ProjectMemberRole>("POST", "/v1/members", {
    projectId: options.projectId,
    body: { user_id: options.userId, role_id: adminRole.id },
  });
}
