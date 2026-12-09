import { afterEach, describe, expect, it, vi } from "vitest";

const MISSING_FROM = /RESEND_SUPPORT_EMAIL is required/;

const clearEmailEnv = () => {
  vi.stubEnv("RESEND_API_KEY", "");
  vi.stubEnv("RESEND_SUPPORT_EMAIL", "");
  vi.stubEnv("LOCAL_EMAIL_OUTBOX", "");
};

describe("getFromEmail", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it("returns the operator setting, trimmed", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_SUPPORT_EMAIL", "  Strait <noreply@mail.example.com> ");

    const { getFromEmail } = await import("@/lib/resend.server");

    expect(getFromEmail()).toBe("Strait <noreply@mail.example.com>");
  });

  it("throws a clear error when a real key is set and the sender is missing", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");

    const { getFromEmail } = await import("@/lib/resend.server");

    expect(() => getFromEmail()).toThrow(MISSING_FROM);
  });

  it("treats a blank sender as missing", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_SUPPORT_EMAIL", "   ");

    const { getFromEmail } = await import("@/lib/resend.server");

    expect(() => getFromEmail()).toThrow(MISSING_FROM);
  });

  it("never falls back to a strait.dev address", async () => {
    clearEmailEnv();

    const { getFromEmail } = await import("@/lib/resend.server");

    expect(getFromEmail()).not.toContain("strait.dev");
  });

  it("does not require a sender when there is no key", async () => {
    clearEmailEnv();

    const { getFromEmail, isEmailConfigured } = await import(
      "@/lib/resend.server"
    );

    expect(isEmailConfigured()).toBe(false);
    expect(() => getFromEmail()).not.toThrow();
  });

  it("does not require a sender for the self-host placeholder key", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_selfhost_placeholder");

    const { getFromEmail, isEmailConfigured } = await import(
      "@/lib/resend.server"
    );

    expect(isEmailConfigured()).toBe(false);
    expect(() => getFromEmail()).not.toThrow();
  });

  it("does not require a sender when the local outbox is forced", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("LOCAL_EMAIL_OUTBOX", "1");

    const { getFromEmail } = await import("@/lib/resend.server");

    expect(() => getFromEmail()).not.toThrow();
  });
});

describe("getResend", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it("fails when building the client for a real key without a sender", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");

    const { getResend } = await import("@/lib/resend.server");

    expect(() => getResend()).toThrow(MISSING_FROM);
  });
});
