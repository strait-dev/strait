import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useCreateApiKey } from "@/hooks/api/use-api-keys";
import {
  useCreateWebhook,
  useRotateProjectWebhookSecret,
} from "@/hooks/api/use-webhooks";
import { useRotateWorkerSigningSecret } from "@/hooks/api/use-workers";

const SECRET = "shown-once";

// Each server function answers with the secret.
vi.mock("@tanstack/react-start", async (original) => ({
  ...(await original<typeof import("@tanstack/react-start")>()),
  createServerFn: () => {
    const builder = {
      validator: () => builder,
      middleware: () => builder,
      handler: () => async () => ({
        secret: SECRET,
        signing_secret: SECRET,
        subscription: { id: "subscription-1" },
      }),
    };
    return builder;
  },
}));
vi.mock("@/lib/auth.server", () => ({ getAuth: vi.fn() }));
vi.mock("@/lib/effect-api.server", () => ({
  apiEffect: vi.fn(),
  runWithSentryReport: vi.fn(),
}));

afterEach(cleanup);

type Creates = () => { mutateAsync: (input: never) => Promise<unknown> };

describe("an answer with a secret that is shown once", () => {
  it.each<[string, Creates]>([
    ["a webhook", useCreateWebhook],
    ["the webhook secret of the project", useRotateProjectWebhookSecret],
    [
      "the signing secret of the workers",
      () => useRotateWorkerSigningSecret(""),
    ],
    ["an API key", useCreateApiKey],
  ])("leaves the cache with the page: %s", async (_name, useCreate) => {
    const client = new QueryClient();
    const { result, unmount } = renderHook(() => useCreate(), {
      wrapper: ({ children }: { children: ReactNode }) => (
        <QueryClientProvider client={client}>{children}</QueryClientProvider>
      ),
    });
    const cached = () =>
      JSON.stringify([
        client
          .getMutationCache()
          .getAll()
          .map(({ state }) => state.data),
        client
          .getQueryCache()
          .getAll()
          .map(({ state }) => state.data),
      ]);

    await act(() => result.current.mutateAsync({} as never));
    expect(cached()).toContain(SECRET);
    unmount();
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(cached()).not.toContain(SECRET);
  });
});
