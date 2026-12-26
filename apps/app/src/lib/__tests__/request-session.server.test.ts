// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { requestSession } from "@/lib/request-session.server";

const server = vi.hoisted(() => ({
  request: undefined as unknown as Request,
  getSession: undefined as unknown as ReturnType<typeof vi.fn>,
}));
server.getSession = vi.fn();

vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => server.request,
  getRequestHeaders: () => server.request.headers,
}));
vi.mock("@/lib/auth.server", () => ({
  getAuth: async () => ({ api: { getSession: server.getSession } }),
}));

const arrive = (cookie: string, method = "GET") => {
  server.request = new Request("http://app.test/", {
    method,
    headers: { cookie },
  });
};

describe("the session of a request", () => {
  beforeEach(() => {
    server.getSession.mockReset();
    server.getSession.mockImplementation(
      async ({ headers }: { headers: Headers }) => ({
        user: { id: headers.get("cookie") },
      })
    );
  });

  it("is read once for all the parts of one page", async () => {
    arrive("ana");

    const read = await Promise.all([requestSession(), requestSession()]);

    expect(read.map((session) => session?.user.id)).toEqual(["ana", "ana"]);
    expect(server.getSession).toHaveBeenCalledTimes(1);
  });

  it("never reaches another request, of the same person or another", async () => {
    arrive("ana");
    await requestSession();
    arrive("bob");
    expect((await requestSession())?.user.id).toBe("bob");

    server.getSession.mockResolvedValue(null);
    arrive("ana");
    expect(await requestSession()).toBeNull();
  });

  it("is read each time in a request that may change it", async () => {
    arrive("ana", "POST");

    await requestSession();
    await requestSession();

    expect(server.getSession).toHaveBeenCalledTimes(2);
  });
});
