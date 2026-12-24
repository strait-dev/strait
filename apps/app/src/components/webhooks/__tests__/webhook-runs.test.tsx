import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { WebhookDetail } from "@/hooks/api/types";
import type * as Webhooks from "@/hooks/api/use-webhooks";
import { EVERY_RUN, runChoiceFields } from "../run-choice";
import { WebhookRunsCard } from "../webhook-runs";

const api = vi.hoisted(() => ({ update: vi.fn() }));

vi.mock("@/hooks/api/use-webhooks", async () => {
  const { useMutation } = await import("@tanstack/react-query");
  return {
    useUpdateWebhook: () => useMutation({ mutationFn: api.update }),
  } as unknown as typeof Webhooks;
});

const WEBHOOK: WebhookDetail = {
  id: "whsub_1",
  project_id: "prj_1",
  webhook_url: "https://example.com",
  event_types: ["run.completed"],
  enabled: true,
  kinds: null,
  top_level_only: false,
  created_at: "2026-01-01T00:00:00Z",
};

const show = (webhook: Partial<WebhookDetail> = {}, canWrite = true) =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      <WebhookRunsCard
        canWrite={canWrite}
        webhook={{ ...WEBHOOK, ...webhook }}
      />
    </QueryClientProvider>
  );

const LEAVE_OUT = /^Leave out runs/;
const box = (name: string | RegExp) => screen.getByRole("checkbox", { name });
const save = () => screen.getByRole("button", { name: "Save" });

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("the runs of a webhook subscription", () => {
  it("names no kind when every kind is chosen", () => {
    expect(runChoiceFields(EVERY_RUN)).toEqual({
      kinds: [],
      top_level_only: false,
    });
    expect(runChoiceFields({ kinds: ["job"], topLevelOnly: true })).toEqual({
      kinds: ["job"],
      top_level_only: true,
    });
  });

  it.each([
    null,
    [],
  ])("shows every kind for a subscription with %s", (kinds) => {
    show({ kinds });

    for (const name of ["Job runs", "Pipeline runs", "Workflow runs"]) {
      expect(box(name).getAttribute("aria-checked")).toBe("true");
    }
  });

  it("sends the changed choice and nothing else", async () => {
    api.update.mockResolvedValue(undefined);
    show({ kinds: ["job", "pipeline"] });
    expect(save()).toHaveProperty("disabled", true);

    fireEvent.click(box("Pipeline runs"));
    fireEvent.click(box(LEAVE_OUT));
    fireEvent.click(save());

    await waitFor(() => expect(api.update).toHaveBeenCalledOnce());
    expect(api.update.mock.calls[0]?.[0]).toEqual({
      id: "whsub_1",
      kinds: ["job"],
      top_level_only: true,
    });
  });

  it("does not save a choice without a kind, which would mean every kind", () => {
    show({ kinds: ["job"] });

    fireEvent.click(box("Job runs"));

    expect(save()).toHaveProperty("disabled", true);
  });

  it("cannot be changed by who may only read", () => {
    show({}, false);

    expect(screen.queryByRole("button", { name: "Save" })).toBeNull();
  });
});
