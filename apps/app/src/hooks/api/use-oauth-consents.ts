import {
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getAuth } from "@/lib/auth.server";
import {
  listAppConsents,
  oauthAppsEnabled,
  revokeAppConsent,
} from "@/lib/oauth-apps.server";
import { parseAndFilterScopes } from "@/lib/oauth-scopes";
import { authMiddleware } from "@/middlewares/auth";

export type OAuthConsentItem = {
  id: string;
  clientId: string;
  clientName: string;
  scopes: string;
  createdAt: string;
};

export type AuthorizedApps = {
  /** Whether apps can ask for access, from OAUTH_APPS_ENABLED. */
  enabled: boolean;
  consents: OAuthConsentItem[];
};

/** Shown while apps can ask for access, and while one still has it. */
export const showAuthorizedApps = (apps: AuthorizedApps | undefined) =>
  !!apps && (apps.enabled || apps.consents.length > 0);

const fetchOAuthConsents = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<AuthorizedApps> => {
    const { adapter } = await (await getAuth()).$context;
    const consents = await listAppConsents(adapter, context.user.id);
    return {
      enabled: oauthAppsEnabled(),
      consents: consents.map((consent) => ({
        ...consent,
        scopes: parseAndFilterScopes(consent.scopes).join(","),
      })),
    };
  });

/** Ends the consent and every token that the app has from the person. */
const revokeOAuthConsentFn = createServerFn({ method: "POST" })
  .validator(z.object({ consentId: z.string().min(1) }))
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const { adapter } = await (await getAuth()).$context;
    await revokeAppConsent(adapter, context.user.id, data.consentId);
    return { success: true };
  });

export const oauthConsentsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.oauthConsents.list.queryKey,
    queryFn: () => fetchOAuthConsents(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useRevokeOAuthConsent = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["oauthConsents", "revoke"],
    mutationFn: (consentId: string) =>
      revokeOAuthConsentFn({ data: { consentId } }),
    onSettled: () => {
      queryClient.invalidateQueries({
        queryKey: queryKeys.oauthConsents._def,
      });
    },
  });
};
