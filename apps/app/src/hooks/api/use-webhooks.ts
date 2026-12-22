import { toast } from "@setluca/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  ListParams,
  PaginatedResponse,
  RunKind,
  WebhookDelivery,
  WebhookDetail,
  WebhookSubscription,
} from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiAnswer, ApiRequestBody } from "@/lib/api/operations";
import { apiErrorStatus } from "@/lib/api-error-status";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type CreateWebhookResult = ApiAnswer<
  "POST",
  "/v2/webhook-subscriptions"
>;

const fetchWebhookSubscriptions = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(
    async ({ context }): Promise<PaginatedResponse<WebhookSubscription>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/webhook-subscriptions")
      );
    }
  );

const fetchWebhookSubscription = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<WebhookDetail> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/webhook-subscriptions/{webhook_subscription_id}", {
        path: { webhook_subscription_id: data.id },
      })
    );
  });

const fetchWebhookDeliveries = createServerFn({ method: "GET" })
  .validator((data: ListParams & { webhookId?: string }) => data)
  .middleware([authMiddleware])
  .handler(
    async ({ context, data }): Promise<PaginatedResponse<WebhookDelivery>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/webhook-deliveries", {
          query: {
            limit: data.limit,
            cursor: data.cursor,
            subscription_id: data.webhookId,
          },
        })
      );
    }
  );

export type CreateWebhookInput = {
  webhook_url: string;
  event_types: string[];
  /** Empty is every kind of run. */
  kinds: RunKind[];
  top_level_only: boolean;
};

const createWebhookFn = createServerFn({ method: "POST" })
  .validator((data: CreateWebhookInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<CreateWebhookResult> => {
    const projectId = await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("POST", "/v2/webhook-subscriptions", {
        body: {
          project_id: projectId,
          webhook_url: data.webhook_url,
          event_types: data.event_types,
          kinds: data.kinds,
          top_level_only: data.top_level_only,
        },
      })
    );
  });

/** A saved URL is read without its path, so a change never sends it back. */
export type UpdateWebhookInput = { id: string } & Pick<
  ApiRequestBody<
    "PATCH",
    "/v2/webhook-subscriptions/{webhook_subscription_id}"
  >,
  "enabled" | "kinds" | "top_level_only"
>;

const updateWebhookFn = createServerFn({ method: "POST" })
  .validator((data: UpdateWebhookInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "PATCH",
        "/v2/webhook-subscriptions/{webhook_subscription_id}",
        {
          path: { webhook_subscription_id: data.id },
          body: {
            enabled: data.enabled,
            kinds: data.kinds,
            top_level_only: data.top_level_only,
          },
        }
      )
    );
  });

const deleteWebhookFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "DELETE",
        "/v2/webhook-subscriptions/{webhook_subscription_id}",
        { path: { webhook_subscription_id: data.id } }
      )
    );
  });

// The API returns a saved subscription's URL as scheme and host only, so the
// test goes by id: Strait sends it to the stored URL with the stored secret.
const testWebhookFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "POST",
        "/v2/webhook-subscriptions/{webhook_subscription_id}/test",
        { path: { webhook_subscription_id: data.id } }
      )
    );
  });

const replayDeliveryFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/webhook-deliveries/{webhook_delivery_id}/replay", {
        path: { webhook_delivery_id: data.id },
      })
    );
  });

export const useReplayDelivery = () =>
  useResourceMutation({
    event: "webhook_delivery_replayed",
    mutate: (id: string) => replayDeliveryFn({ data: { id } }),
    keys: [queryKeys.webhooks.deliveries._def],
    done: "Sending it again.",
    failed: "The delivery was not sent again.",
  });

/** When the webhook secret of the project was made. Null before the first. */
export type WebhookSecretDates = ApiAnswer<
  "GET",
  "/v2/settings/webhook-secret"
>;

/** The new secret in the clear: no other answer has it. */
export type RotatedWebhookSecret = ApiAnswer<
  "POST",
  "/v2/settings/webhook-secret/rotate"
>;

const fetchProjectWebhookSecret = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<WebhookSecretDates | null> => {
    await requireActiveProjectAccess(context);
    try {
      return await runWithSentryReport(
        apiEffect("GET", "/v2/settings/webhook-secret"),
        (error) => apiErrorStatus(error) === 404
      );
    } catch (error) {
      if (apiErrorStatus(error) === 404) {
        return null;
      }
      throw error;
    }
  });

const rotateProjectWebhookSecretFn = createServerFn({ method: "POST" })
  .validator((data: { grace_period_secs: number }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<RotatedWebhookSecret> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("POST", "/v2/settings/webhook-secret/rotate", { body: data })
    );
  });

export const projectWebhookSecretQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.webhooks.projectSecret.queryKey,
    queryFn: () => fetchProjectWebhookSecret(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useRotateProjectWebhookSecret = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["webhooks", "rotateProjectSecret"],
    // The answer holds the secret, so it must not stay in the mutation cache.
    gcTime: 0,
    mutationFn: (data: { grace_period_secs: number }) =>
      rotateProjectWebhookSecretFn({ data }),
    onSuccess: () => {
      getPostHog()?.capture("project_webhook_secret_rotated");
    },
    onError: (err) => {
      toast.error("Failed to change the webhook secret.");
      getPostHog()?.capture("mutation_error", {
        action: "project_webhook_secret_rotated",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({
        queryKey: queryKeys.webhooks.projectSecret.queryKey,
      });
    },
  });
};

export const webhooksQueryOptions = (search?: ListParams) =>
  queryOptions({
    queryKey: queryKeys.webhooks.list(search).queryKey,
    queryFn: () => fetchWebhookSubscriptions(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const webhookQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.webhooks.detail(id).queryKey,
    queryFn: () => fetchWebhookSubscription({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const webhookDeliveriesQueryOptions = (webhookId: string) =>
  queryOptions({
    queryKey: queryKeys.webhooks.deliveries(webhookId).queryKey,
    queryFn: () => fetchWebhookDeliveries({ data: { webhookId } }),
    enabled: !!webhookId,
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useCreateWebhook = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["webhooks", "create"],
    // The answer holds the signing secret, so it must not stay in the mutation
    // cache.
    gcTime: 0,
    mutationFn: (data: CreateWebhookInput) => createWebhookFn({ data }),
    onSuccess: (data) => {
      getPostHog()?.capture("webhook_created", {
        webhook_id: data.id,
      });
    },
    onError: (err) => {
      toast.error("Failed to create webhook.");
      getPostHog()?.capture("mutation_error", {
        action: "webhook_created",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.webhooks._def });
    },
  });
};

export const useUpdateWebhook = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["webhooks", "update"],
    mutationFn: (data: UpdateWebhookInput) => updateWebhookFn({ data }),
    onSuccess: (_data, { id }) => {
      toast.success("Webhook changed.");
      getPostHog()?.capture("webhook_updated", { webhook_id: id });
    },
    onError: (err, { id }) => {
      toast.error("Failed to change webhook.");
      getPostHog()?.capture("mutation_error", {
        action: "webhook_updated",
        error_message: err instanceof Error ? err.message : "Unknown error",
        webhook_id: id,
      });
    },
    // Waits for the read, so that the page does not show the old choice again.
    onSettled: () =>
      queryClient.invalidateQueries({ queryKey: queryKeys.webhooks._def }),
  });
};

export const useDeleteWebhook = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["webhooks", "delete"],
    mutationFn: (id: string) => deleteWebhookFn({ data: { id } }),
    onMutate: async (id) => {
      await queryClient.cancelQueries({
        queryKey: queryKeys.webhooks.list._def,
      });

      const previousLists = queryClient.getQueriesData<
        PaginatedResponse<WebhookSubscription>
      >({ queryKey: queryKeys.webhooks.list._def });

      queryClient.setQueriesData<PaginatedResponse<WebhookSubscription>>(
        { queryKey: queryKeys.webhooks.list._def },
        (old) =>
          old ? { ...old, data: old.data.filter((w) => w.id !== id) } : old
      );

      return { previousLists };
    },
    onSuccess: (_data, id) => {
      getPostHog()?.capture("webhook_deleted", { webhook_id: id });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to delete webhook.");
      if (context?.previousLists) {
        for (const [key, data] of context.previousLists) {
          queryClient.setQueryData(key, data);
        }
      }
      getPostHog()?.capture("mutation_error", {
        action: "webhook_deleted",
        error_message: err instanceof Error ? err.message : "Unknown error",
        webhook_id: variables,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.webhooks._def });
    },
  });
};

export const useTestWebhook = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["webhooks", "test"],
    mutationFn: (subscriptionId: string) =>
      testWebhookFn({ data: { id: subscriptionId } }),
    onSuccess: () => {
      getPostHog()?.capture("webhook_tested");
    },
    onError: (err) => {
      toast.error("Failed to test webhook.");
      getPostHog()?.capture("mutation_error", {
        action: "webhook_tested",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({
        queryKey: queryKeys.webhooks.deliveries._def,
      });
    },
  });
};
