import {
  MutationCache,
  QueryCache,
  QueryClient,
  QueryClientProvider,
} from "@tanstack/react-query";
import { createRouter } from "@tanstack/react-router";
import { setupRouterSsrQueryIntegration } from "@tanstack/react-router-ssr-query";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { PostHogProvider } from "@/components/providers/posthog-provider";
import { forgetSession } from "@/lib/auth-handler";
import { queryRetryDelay, shouldRetryQuery } from "@/lib/query-retry";
import { captureException, initializeSentry } from "@/lib/sentry";
import { routeTree } from "./routeTree.gen";

export const getRouter = () => {
  const queryClient: QueryClient = new QueryClient({
    queryCache: new QueryCache({
      onError: (error, query) => {
        captureException(error, {
          tags: {
            location: "query",
            queryKey: JSON.stringify(query.queryKey),
          },
        });
      },
    }),
    mutationCache: new MutationCache({
      // The active project and organization are part of the session.
      onSuccess: forgetSession,
      onError: (error, _variables, _context, mutation) => {
        forgetSession();
        captureException(error, {
          tags: {
            location: "mutation",
            mutationKey: mutation.options.mutationKey
              ? JSON.stringify(mutation.options.mutationKey)
              : undefined,
          },
        });
      },
    }),
    defaultOptions: {
      queries: {
        retry: shouldRetryQuery,
        retryDelay: queryRetryDelay,
        staleTime: 5 * 60 * 1000,
      },
    },
  });

  const router = createRouter({
    routeTree,
    context: {
      queryClient,
      isAuthenticated: false,
      session: null,
    },
    scrollRestoration: true,
    // A link that is pointed at loads its page. The data goes through React Query, which decides how fresh it is.
    defaultPreload: "intent",
    defaultPreloadStaleTime: 0,
    defaultStructuralSharing: true,
    defaultNotFoundComponent: NotFound,
    defaultErrorComponent: ({ error }) => <ErrorComponent error={error} />,
    Wrap: ({ children }) => (
      <QueryClientProvider client={queryClient}>
        <PostHogProvider>{children}</PostHogProvider>
      </QueryClientProvider>
    ),
  });

  const { invalidate } = router;
  router.invalidate = (options) => {
    forgetSession();
    return invalidate(options);
  };

  setupRouterSsrQueryIntegration({
    router,
    queryClient,
    wrapQueryClient: false,
  });

  initializeSentry(router);

  return router;
};

// Register the router instance for type safety
declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof getRouter>;
  }
}
