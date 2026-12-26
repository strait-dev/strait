import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { accountsQueryOptions } from "@/hooks/auth/use-account";
import Account from "../account";

vi.mock("@/lib/auth-client", () => ({ authClient: {} }));
vi.mock("../linked-accounts", () => ({ default: () => null }));
vi.mock("../passkey-management", () => ({ default: () => null }));
vi.mock("../personal-info", () => ({ default: () => null }));
vi.mock("../session-management", () => ({ default: () => null }));

const WHEN_ASKED = /asked only when you sign in with your password/;
const DELETION = /delete/i;

afterEach(cleanup);

const renderAccount = (twoFactorEnabled: boolean) => {
  const client = new QueryClient({
    defaultOptions: { queries: { staleTime: Number.POSITIVE_INFINITY } },
  });
  client.setQueryData(accountsQueryOptions().queryKey, [
    { providerId: "credential" },
  ] as never);
  const user = { id: "u", email: "u@example.com", name: "U", twoFactorEnabled };
  render(
    <QueryClientProvider client={client}>
      <Account user={user as never} />
    </QueryClientProvider>
  );
};

it.each([
  true,
  false,
])("says when the two-factor code is asked (enabled: %s)", (enabled) => {
  renderAccount(enabled);

  expect(screen.getByText(WHEN_ASKED).textContent).toContain(
    "A sign-in with a magic link, a passkey, Google or GitHub does not ask for it."
  );
});

it("offers no account deletion, which no route answers", () => {
  renderAccount(false);

  expect(screen.getAllByText("Change password").length).toBeGreaterThan(0);
  expect(screen.queryByText(DELETION)).toBeNull();
});
