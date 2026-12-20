import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type * as Webhooks from "@/hooks/api/use-webhooks";
import { ProjectWebhookSecret } from "../project-webhook-secret";

const api = vi.hoisted(() => ({
  read: vi.fn(),
  rotate: vi.fn(),
}));

vi.mock("@/hooks/api/use-webhooks", async () => {
  const { useMutation } = await import("@tanstack/react-query");
  return {
    projectWebhookSecretQueryOptions: () => ({
      queryKey: ["secret"],
      queryFn: api.read,
    }),
    useRotateProjectWebhookSecret: () =>
      useMutation({ mutationFn: api.rotate }),
  } as unknown as typeof Webhooks;
});

const DATES = {
  created_at: "2026-01-01T00:00:00Z",
  rotated_at: null,
  previous_expires_at: null,
};

const show = (canRotate = true) =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      <ProjectWebhookSecret canRotate={canRotate} />
    </QueryClientProvider>
  );

describe("the webhook secret of the project", () => {
  beforeEach(() => {
    api.read.mockResolvedValue(DATES);
    api.rotate.mockResolvedValue({ ...DATES, secret: "whsec_new" });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("is rotated with a day of grace and shown until it is dismissed", async () => {
    show();
    fireEvent.click(
      await screen.findByRole("button", { name: "Rotate secret" })
    );
    fireEvent.submit(
      (await screen.findByLabelText("Keep the old secret for")).closest(
        "form"
      ) as HTMLFormElement
    );

    const shown = await screen.findByLabelText("Webhook secret of the project");
    expect((shown as HTMLInputElement).value).toBe("whsec_new");
    expect(api.rotate.mock.calls[0]?.[0]).toEqual({
      grace_period_secs: 86_400,
    });

    fireEvent.click(screen.getByRole("button", { name: "Done" }));
    await waitFor(() =>
      expect(
        screen.queryByLabelText("Webhook secret of the project")
      ).toBeNull()
    );
  });

  it("is made at once for a project that has none", async () => {
    api.read.mockResolvedValue(null);
    show();

    fireEvent.click(
      await screen.findByRole("button", { name: "Create secret" })
    );

    await screen.findByLabelText("Webhook secret of the project");
  });

  it("cannot be rotated by who may only read", async () => {
    show(false);

    await screen.findByText("Created Jan 1, 2026, 12:00 AM UTC.");
    expect(screen.queryByRole("button", { name: "Rotate secret" })).toBeNull();
  });
});
