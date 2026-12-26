import { queryOptions, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, notFound, redirect } from "@tanstack/react-router";
import { createIsomorphicFn, createServerFn } from "@tanstack/react-start";
import { getRequest, getRequestHeaders } from "@tanstack/react-start/server";
import { useState } from "react";
import { z } from "zod";
import AuthLayout from "@/components/(auth)/auth-layout";
import ConsentRequest, {
  type ConsentStatus,
} from "@/components/(auth)/consent-request";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { getAuth } from "@/lib/auth.server";
import { oauthAppsEnabled } from "@/lib/oauth-apps.server";
import { readConsentRequest } from "@/lib/oauth-consent.server";
import { OAUTH_CONSENT_PAGE, OAUTH_LOGIN_PAGE } from "@/lib/oauth-scopes";
import { captureException } from "@/lib/sentry";
import { seoHead } from "@/lib/seo";
import { authMiddleware } from "@/middlewares/auth";

/**
 * The query as it is in the address. The OAuth provider signed each parameter,
 * and the search of the router changes numbers and repeated names.
 */
const signedQuery = createIsomorphicFn()
  .server(() => new URL(getRequest().url).search.slice(1))
  .client(() => window.location.search.slice(1));

/** The page answers as one that does not exist while apps are off. */
const requireOAuthApps = createServerFn({ method: "GET" }).handler(() => {
  if (!oauthAppsEnabled()) {
    throw notFound();
  }
});

const fetchConsentRequest = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator(z.object({ query: z.string() }))
  .handler(({ data }) => readConsentRequest(data.query));

const consentRequestQueryOptions = (query: string) =>
  queryOptions({
    queryKey: ["oauth-consent-request", query],
    queryFn: () => fetchConsentRequest({ data: { query } }),
    staleTime: 60_000,
    retry: false,
  });

const submitConsent = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(z.object({ accept: z.boolean(), query: z.string() }))
  .handler(async ({ data }) => {
    if (!(oauthAppsEnabled() && (await readConsentRequest(data.query)))) {
      throw new Error("This authorization request is not valid.");
    }
    return await (await getAuth()).api.oauth2Consent({
      body: { accept: data.accept, oauth_query: data.query },
      headers: getRequestHeaders(),
    });
  });

export const Route = createFileRoute("/(auth)/oauth/consent")({
  // As it is: a search that is changed here also changes the address, and the
  // signature of the request covers every parameter of it.
  validateSearch: (search: Record<string, unknown>) => search,
  beforeLoad: async ({ context }) => {
    await requireOAuthApps();
    const query = signedQuery();
    if (!context.isAuthenticated) {
      throw redirect({
        to: OAUTH_LOGIN_PAGE,
        search: { redirect: `${OAUTH_CONSENT_PAGE}?${query}` },
      });
    }
  },
  loader: async ({ context }) => {
    const query = signedQuery();
    await context.queryClient.ensureQueryData(
      consentRequestQueryOptions(query)
    );
    return { query };
  },
  head: () =>
    seoHead({
      title: "Authorize application",
      description:
        "Review and authorize an application requesting access to your Strait account.",
      path: "/oauth/consent",
    }),
  errorComponent: ErrorComponent,
  notFoundComponent: NotFound,
  component: OAuthConsentPage,
});

function OAuthConsentPage() {
  const { query } = Route.useLoaderData();
  const { data: request } = useSuspenseQuery(consentRequestQueryOptions(query));
  const [status, setStatus] = useState<ConsentStatus>("idle");
  const [error, setError] = useState<string | null>(null);

  if (!request) {
    return <ConsentRefused />;
  }

  async function answer(accept: boolean) {
    setStatus(accept ? "authorizing" : "denying");
    setError(null);
    try {
      const { url } = await submitConsent({ data: { accept, query } });
      window.location.href = url;
    } catch (err) {
      captureException(err, {
        tags: { feature: "oauth", action: "consent_submit" },
      });
      setStatus("idle");
      setError(
        err instanceof Error
          ? err.message
          : "Unable to process authorization request. Try again."
      );
    }
  }

  return (
    <ConsentRequest
      error={error}
      onAnswer={answer}
      request={request}
      status={status}
    />
  );
}

function ConsentRefused() {
  return (
    <AuthLayout
      description="Strait cannot confirm which app sent this request."
      title="Invalid request"
    >
      <p className="text-center text-muted-foreground text-sm">
        The app is not registered, the address it asked to return to is not one
        of its own, or the link is not complete. Nothing was authorized. Start
        again from the app you were using.
      </p>
    </AuthLayout>
  );
}
