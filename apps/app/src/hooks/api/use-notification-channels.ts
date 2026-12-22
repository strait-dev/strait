import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import {
  DEFAULT_GC_TIME,
  DEFAULT_STALE_TIME,
  HIGH_CHURN_STALE_TIME,
} from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import type { NewChannel } from "@/lib/notification-channel";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

/** A channel without its config, which can hold a secret. */
export type NotificationChannel = Omit<
  ApiAnswer<"GET", "/v2/notification-channels">["data"][number],
  "config"
>;
/** A delivery without its payload, which the page does not show. */
export type NotificationDelivery = Omit<
  ApiAnswer<"GET", "/v2/notification-deliveries">["data"][number],
  "payload"
>;

const fetchChannels = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(
    async ({ context }): Promise<PaginatedResponse<NotificationChannel>> => {
      await requireActiveProjectAccess(context);
      const page = await runWithSentryReport(
        apiEffect("GET", "/v2/notification-channels")
      );
      return {
        ...page,
        data: page.data.map(({ config: _hidden, ...channel }) => channel),
      };
    }
  );

const fetchDeliveries = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(
    async ({
      context,
      data,
    }): Promise<PaginatedResponse<NotificationDelivery>> => {
      await requireActiveProjectAccess(context);
      const page = await runWithSentryReport(
        apiEffect("GET", "/v2/notification-deliveries", {
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
      return {
        ...page,
        data: page.data.map(({ payload: _hidden, ...delivery }) => delivery),
      };
    }
  );

const createChannelFn = createServerFn({ method: "POST" })
  .validator((data: NewChannel) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/notification-channels", { body: data })
    );
  });

const setChannelEnabledFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; enabled: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "PATCH",
        "/v2/notification-channels/{notification_channel_id}",
        {
          path: { notification_channel_id: data.id },
          body: { enabled: data.enabled },
        }
      )
    );
  });

const deleteChannelFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "DELETE",
        "/v2/notification-channels/{notification_channel_id}",
        { path: { notification_channel_id: data.id } }
      )
    );
  });

export const channelsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.notificationChannels.list.queryKey,
    queryFn: () => fetchChannels(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const notificationDeliveriesQueryOptions = (search: ListParams) =>
  queryOptions({
    queryKey: queryKeys.notificationChannels.deliveries(search).queryKey,
    queryFn: () => fetchDeliveries({ data: search }),
    staleTime: HIGH_CHURN_STALE_TIME,
    placeholderData: keepPreviousData,
  });

const keys = [queryKeys.notificationChannels._def];

export const useCreateChannel = () =>
  useResourceMutation({
    event: "notification_channel_created",
    mutate: (data: NewChannel) => createChannelFn({ data }),
    keys,
    done: "Channel created.",
    failed: "The channel was not created.",
    // The address of a channel lets anyone post to it.
    secret: true,
  });

export const useSetChannelEnabled = () =>
  useResourceMutation({
    event: "notification_channel_changed",
    mutate: (data: { id: string; enabled: boolean }) =>
      setChannelEnabledFn({ data }),
    keys,
    failed: "The channel did not change.",
  });

export const useDeleteChannel = () =>
  useResourceMutation({
    event: "notification_channel_deleted",
    mutate: (data: { id: string }) => deleteChannelFn({ data }),
    keys,
    done: "Channel deleted.",
    failed: "The channel was not deleted.",
  });
