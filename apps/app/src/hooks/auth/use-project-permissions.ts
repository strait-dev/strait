import { queryOptions, useQuery } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { authMiddleware } from "@/middlewares/auth";
import { projectPermissions } from "@/middlewares/project-role";
import { requireActiveProjectAccess } from "@/middlewares/require-access";
import { queryKeys } from "../query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "../utils";

import {
  emptyProjectPermissionFlags,
  flagsFromPermissions,
} from "./project-permissions";

export type { ProjectPermissionFlags } from "./project-permissions";

const fetchProjectPermissionsFn = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    const projectId = await requireActiveProjectAccess(context);
    const permissions = await projectPermissions(projectId, context.user.id);

    if (!permissions) {
      return emptyProjectPermissionFlags;
    }

    return flagsFromPermissions(permissions);
  });

const projectPermissionsQueryOptions = (projectId?: string | null) =>
  queryOptions({
    queryKey: queryKeys.projectPermissions.detail(projectId ?? "none").queryKey,
    queryFn: () => fetchProjectPermissionsFn(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    enabled: !!projectId,
  });

export function useProjectPermissions(projectId?: string | null) {
  const isHydrated = useIsHydrated();
  const query = useQuery(projectPermissionsQueryOptions(projectId));

  return {
    ...query,
    isHydrated,
    permissions:
      isHydrated && query.data ? query.data : emptyProjectPermissionFlags,
  };
}
