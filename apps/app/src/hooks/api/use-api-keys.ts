import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import { API_KEY_PERMISSIONS } from "@/lib/api-key-permissions";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const allowedApiKeyScopes = new Set<string>(API_KEY_PERMISSIONS);

function validateApiKeyScopes(scopes: string[]): void {
  if (scopes.length === 0) {
    throw new Error("At least one scope is required");
  }
  for (const scope of scopes) {
    if (!allowedApiKeyScopes.has(scope)) {
      throw new Error("Unsupported API key scope");
    }
  }
}

const fetchApiKeys = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/api-keys", {
        query: { limit: data.limit, cursor: data.cursor },
      })
    );
  });

const createApiKeyFn = createServerFn({ method: "POST" })
  .validator(
    (data: { name: string; scopes: string[]; expiresInDays?: number }) => data
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const projectId = await requireActiveProjectAccess(context);
    validateApiKeyScopes(data.scopes);
    return await runWithSentryReport(
      apiEffect("POST", "/v2/api-keys", {
        body: {
          name: data.name,
          project_id: projectId,
          scopes: data.scopes,
          expires_in_days: data.expiresInDays,
        },
      })
    );
  });

const revokeApiKeyFn = createServerFn({ method: "POST" })
  .validator((data: { keyId: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/api-keys/{api_key_id}", {
        path: { api_key_id: data.keyId },
      })
    );
  });

const rotateApiKeyFn = createServerFn({ method: "POST" })
  .validator((data: { keyId: string; graceSecs: number }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<{ key: string }> => {
    await requireActiveProjectAccess(context);
    const { key } = await runWithSentryReport(
      apiEffect("POST", "/v2/api-keys/{api_key_id}/rotate", {
        path: { api_key_id: data.keyId },
        body: { grace_period_secs: data.graceSecs },
      })
    );
    return { key };
  });

export const useRotateApiKey = () =>
  useResourceMutation({
    event: "api_key_rotated",
    mutate: (data: { keyId: string; graceSecs: number }) =>
      rotateApiKeyFn({ data }),
    keys: [queryKeys.apiKeys._def],
    failed: "The key was not rotated.",
    secret: true,
  });

export const apiKeysQueryOptions = (search?: ListParams) =>
  queryOptions({
    queryKey: queryKeys.apiKeys.list(search).queryKey,
    queryFn: () => fetchApiKeys({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const useCreateApiKey = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["apiKeys", "create"],
    // The answer holds the key itself, so it must not stay in the mutation cache.
    gcTime: 0,
    mutationFn: (data: {
      name: string;
      scopes: string[];
      expiresInDays?: number;
    }) => createApiKeyFn({ data }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("api_key_created", {
        key_name: variables.name,
        scopes: variables.scopes,
      });
    },
    onError: (err, variables) => {
      getPostHog()?.capture("mutation_error", {
        action: "api_key_created",
        error_message: err instanceof Error ? err.message : "Unknown error",
        key_name: variables.name,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.apiKeys._def });
    },
  });
};

export const useRevokeApiKey = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["apiKeys", "revoke"],
    mutationFn: (keyId: string) => revokeApiKeyFn({ data: { keyId } }),
    onSuccess: (_data, keyId) => {
      getPostHog()?.capture("api_key_revoked", { key_id: keyId });
    },
    onError: (err, variables) => {
      getPostHog()?.capture("mutation_error", {
        action: "api_key_revoked",
        error_message: err instanceof Error ? err.message : "Unknown error",
        key_id: variables,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.apiKeys._def });
    },
  });
};
