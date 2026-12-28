import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type * as Environments from "@/hooks/api/use-environments";
import type * as Workers from "@/hooks/api/use-workers";
import { WorkerSigningSecret } from "../worker-signing-secret";

const api = vi.hoisted(() => ({
  read: vi.fn(),
  rotate: vi.fn(),
  remove: vi.fn(),
}));

vi.mock("@/hooks/api/use-environments", () => ({
  environmentsQueryOptions: () =>
    ({
      queryKey: ["environments"],
      queryFn: () => ({ data: [{ id: "env_1", name: "Staging" }] }),
    }) as unknown as ReturnType<typeof Environments.environmentsQueryOptions>,
}));
vi.mock("@/hooks/api/use-workers", async () => {
  const { useMutation } = await import("@tanstack/react-query");
  return {
    workerSigningSecretQueryOptions: (environment: string) => ({
      queryKey: ["secret", environment],
      queryFn: () => api.read(environment),
    }),
    useRotateWorkerSigningSecret: (environment: string) =>
      useMutation({
        mutationFn: (data: object) => api.rotate({ environment, ...data }),
      }),
    useDeleteWorkerSigningSecret: (environment: string) =>
      useMutation({ mutationFn: () => api.remove(environment) }),
  } as unknown as typeof Workers;
});

const DATES = {
  created_at: "2026-01-01T00:00:00Z",
  rotated_at: null,
  previous_expires_at: null,
};
const TITLE = "Signing secret of your workers";

const show = (canChange = true) =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      <WorkerSigningSecret canChange={canChange} />
    </QueryClientProvider>
  );

async function choose(environment: string) {
  await screen.findByRole("option", { name: "Staging" });
  fireEvent.change(screen.getByLabelText("Environment of the API key"), {
    target: { value: environment },
  });
}

describe("the signing secret of the workers", () => {
  beforeEach(() => {
    api.read.mockImplementation((environment: string) =>
      Promise.resolve(environment ? DATES : null)
    );
    api.rotate.mockResolvedValue({ ...DATES, secret: "whsec_new" });
    api.remove.mockResolvedValue(undefined);
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("is made for keys without an environment, and leaves the screen with the choice", async () => {
    show();
    fireEvent.click(
      await screen.findByRole("button", { name: "Create secret" })
    );
    const shown = await screen.findByLabelText(TITLE);
    expect((shown as HTMLInputElement).value).toBe("whsec_new");
    expect(api.rotate).toHaveBeenCalledWith({
      environment: "",
      grace_period_secs: 86_400,
    });

    await choose("env_1");
    await screen.findByText("Created Jan 1, 2026, 12:00 AM UTC.");
    expect(screen.queryByLabelText(TITLE)).toBeNull();
  });

  it("is rotated for the chosen environment, with a day of grace", async () => {
    show();
    await choose("env_1");
    fireEvent.click(
      await screen.findByRole("button", { name: "Rotate secret" })
    );
    fireEvent.submit(
      (await screen.findByLabelText("Keep the old secret for")).closest(
        "form"
      ) as HTMLFormElement
    );
    await screen.findByLabelText(TITLE);
    expect(api.rotate).toHaveBeenCalledWith({
      environment: "env_1",
      grace_period_secs: 86_400,
    });
  });

  it("is deleted only after the question", async () => {
    show();
    await choose("env_1");
    fireEvent.click(
      await screen.findByRole("button", { name: "Delete secret" })
    );
    const dialog = await screen.findByRole("alertdialog");
    expect(dialog.textContent).toContain("Strait stops signing at once.");
    expect(api.remove).not.toHaveBeenCalled();
    fireEvent.click(
      Array.from(dialog.querySelectorAll("button")).find(
        ({ textContent }) => textContent === "Delete secret"
      ) as HTMLButtonElement
    );
    await waitFor(() => expect(api.remove).toHaveBeenCalledWith("env_1"));
  });

  it("cannot be changed by who may only read", async () => {
    show(false);
    await choose("env_1");
    await screen.findByText("Created Jan 1, 2026, 12:00 AM UTC.");
    expect(screen.queryByRole("button", { name: "Rotate secret" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Delete secret" })).toBeNull();
  });
});
