import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { reuseSession } from "@/lib/session-reuse";

type Person = { user: string };

describe("the session that pages share", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("is read once for reads close together, also when they overlap", async () => {
    const read = vi.fn(async (): Promise<Person | null> => ({ user: "a" }));
    const session = reuseSession(read);

    const answers = await Promise.all([session.read(), session.read()]);
    vi.advanceTimersByTime(9000);
    await session.read();

    expect(answers).toEqual([{ user: "a" }, { user: "a" }]);
    expect(read).toHaveBeenCalledTimes(1);
  });

  it("is read again after ten seconds", async () => {
    const read = vi.fn(async (): Promise<Person | null> => ({ user: "a" }));
    const session = reuseSession(read);

    await session.read();
    vi.advanceTimersByTime(10_000);
    await session.read();

    expect(read).toHaveBeenCalledTimes(2);
  });

  it("is read again after a change, also while the old read is still open", async () => {
    let answerOld: (person: Person) => void = () => undefined;
    const read = vi
      .fn<() => Promise<Person | null>>()
      .mockReturnValueOnce(
        new Promise((resolve) => {
          answerOld = resolve;
        })
      )
      .mockResolvedValue(null);
    const session = reuseSession(read);

    const old = session.read();
    session.forget();
    const now = session.read();
    answerOld({ user: "a" });

    expect(await old).toEqual({ user: "a" });
    expect(await now).toBeNull();
    expect(await session.read()).toBeNull();
  });

  it("remembers neither a person who is signed out nor a failure", async () => {
    const read = vi
      .fn<() => Promise<Person | null>>()
      .mockResolvedValueOnce(null)
      .mockRejectedValueOnce(new Error("offline"))
      .mockResolvedValue({ user: "a" });
    const session = reuseSession(read);

    expect(await session.read()).toBeNull();
    await expect(session.read()).rejects.toThrow("offline");
    expect(await session.read()).toEqual({ user: "a" });
  });

  it("is never shared on the server, where each read is for another person", async () => {
    vi.stubGlobal("window", undefined);
    const read = vi
      .fn<() => Promise<Person | null>>()
      .mockResolvedValueOnce({ user: "a" })
      .mockResolvedValueOnce({ user: "b" });
    const session = reuseSession(read);

    expect(await session.read()).toEqual({ user: "a" });
    expect(await session.read()).toEqual({ user: "b" });
  });
});
