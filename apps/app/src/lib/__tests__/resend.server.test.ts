import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const MISSING_FROM = /RESEND_FROM_EMAIL is required/;
const BAD_FROM = /RESEND_FROM_EMAIL must be/;

const resendSend = vi.fn();
vi.mock("resend", () => ({
  Resend: class {
    emails = { send: resendSend };
  },
}));

const clearEmailEnv = () => {
  vi.stubEnv("RESEND_API_KEY", "");
  vi.stubEnv("RESEND_FROM_EMAIL", "");
  vi.stubEnv("LOCAL_EMAIL_OUTBOX", "");
};

const message = {
  to: "user@example.com",
  subject: "Hello",
  html: "<p>Hello</p>",
  text: "Hello",
};

describe("checkEmailConfig", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it("is ok for a real key with a from address", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", "  Strait <noreply@mail.example.com> ");

    const { checkEmailConfig } = await import("@/lib/resend.server");

    expect(checkEmailConfig()).toEqual({
      ok: true,
      from: "Strait <noreply@mail.example.com>",
    });
  });

  it("reports a missing sender for a real key instead of throwing", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");

    const { checkEmailConfig } = await import("@/lib/resend.server");
    const status = checkEmailConfig();

    expect(status.ok).toBe(false);
    expect(status.ok ? "" : status.message).toMatch(MISSING_FROM);
  });

  it("treats a blank sender as missing", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", "   ");

    const { checkEmailConfig } = await import("@/lib/resend.server");
    const status = checkEmailConfig();

    expect(status.ok ? "" : status.message).toMatch(MISSING_FROM);
  });

  it.each([
    "x",
    "noreply",
    "noreply@",
    "a@example.com, b@example.com",
    "Strait noreply@example.com",
  ])("refuses %j, which the server refuses too, naming the setting", async (from) => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", from);

    const { checkEmailConfig } = await import("@/lib/resend.server");
    const status = checkEmailConfig();

    expect(status.ok).toBe(false);
    expect(status.ok ? "" : status.message).toMatch(BAD_FROM);
  });

  it("does not require a sender when there is no key", async () => {
    clearEmailEnv();

    const { checkEmailConfig } = await import("@/lib/resend.server");

    expect(checkEmailConfig().ok).toBe(true);
  });

  it("does not require a sender for the self-host placeholder key", async () => {
    clearEmailEnv();
    const { SELFHOST_PLACEHOLDER_KEY, checkEmailConfig } = await import(
      "@/lib/resend.server"
    );
    vi.stubEnv("RESEND_API_KEY", SELFHOST_PLACEHOLDER_KEY);

    expect(checkEmailConfig().ok).toBe(true);
  });

  it("does not require a sender when the local outbox is forced", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("LOCAL_EMAIL_OUTBOX", "1");

    const { checkEmailConfig } = await import("@/lib/resend.server");

    expect(checkEmailConfig().ok).toBe(true);
  });

  it("works the setting out once and keeps the answer", async () => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");

    const { checkEmailConfig } = await import("@/lib/resend.server");
    const first = checkEmailConfig();
    vi.stubEnv("RESEND_FROM_EMAIL", "noreply@mail.example.com");

    expect(checkEmailConfig()).toBe(first);
  });
});

describe("the self-host placeholder key", () => {
  it("is the key the self-host compose file passes when the operator sets none", async () => {
    const { SELFHOST_PLACEHOLDER_KEY } = await import("@/lib/resend.server");
    const compose = fs.readFileSync(
      path.resolve(
        import.meta.dirname,
        "../../../../../docker-compose.selfhost.yml"
      ),
      "utf-8"
    );

    expect(compose).toContain(
      `RESEND_API_KEY: \${RESEND_API_KEY:-${SELFHOST_PLACEHOLDER_KEY}}`
    );
  });
});

describe("sendEmail", () => {
  let outbox: string;

  beforeEach(() => {
    outbox = path.join(
      fs.mkdtempSync(path.join(os.tmpdir(), "strait-mail-")),
      "outbox.jsonl"
    );
    resendSend.mockReset();
    resendSend.mockResolvedValue({ data: { id: "email_1" }, error: null });
    clearEmailEnv();
    vi.stubEnv("LOCAL_EMAIL_OUTBOX_PATH", outbox);
  });

  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  const sent = () =>
    fs
      .readFileSync(outbox, "utf-8")
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));

  it("supplies the operator's from address, trimmed", async () => {
    vi.stubEnv("RESEND_API_KEY", "re_e2e_local");
    vi.stubEnv("RESEND_FROM_EMAIL", "  Strait <noreply@mail.example.com> ");

    const { sendEmail } = await import("@/lib/resend.server");
    await sendEmail(message);

    expect(sent()).toEqual([
      expect.objectContaining({
        from: "Strait <noreply@mail.example.com>",
        to: "user@example.com",
        subject: "Hello",
      }),
    ]);
  });

  it("CFG-050 sends from the address the startup check accepted", async () => {
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", "noreply@mail.example.com");

    const { checkEmailConfig, sendEmail } = await import("@/lib/resend.server");
    checkEmailConfig();
    vi.stubEnv("RESEND_FROM_EMAIL", "not an address");
    await sendEmail(message);

    expect(resendSend).toHaveBeenCalledWith({
      from: "noreply@mail.example.com",
      ...message,
    });
  });

  it("never falls back to a strait.dev address", async () => {
    const { sendEmail } = await import("@/lib/resend.server");
    await sendEmail(message);

    expect(sent()[0].from).not.toContain("strait.dev");
  });

  it("sends a real key's mail through Resend from the operator's address", async () => {
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", "noreply@mail.example.com");

    const { sendEmail } = await import("@/lib/resend.server");
    await expect(sendEmail(message)).resolves.toEqual({
      data: { id: "email_1" },
      error: null,
    });

    expect(resendSend).toHaveBeenCalledWith({
      from: "noreply@mail.example.com",
      ...message,
    });
  });

  it("fails with the setting named when a real key has no sender, and sends nothing", async () => {
    vi.stubEnv("RESEND_API_KEY", "re_real_key");

    const { sendEmail } = await import("@/lib/resend.server");

    await expect(sendEmail(message)).rejects.toThrow(MISSING_FROM);
    expect(resendSend).not.toHaveBeenCalled();
  });
});

describe("the from address rule the server shares", () => {
  const table: {
    accepted: string[];
    refused: string[];
    ascii_padded: string[];
    invisible: string[];
  } = JSON.parse(
    fs.readFileSync(
      path.resolve(
        import.meta.dirname,
        "../../../../strait/internal/config/testdata/from_addresses.json"
      ),
      "utf-8"
    )
  );

  const statusFor = async (from: string) => {
    clearEmailEnv();
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", from);
    vi.resetModules();
    const { checkEmailConfig } = await import("@/lib/resend.server");
    return checkEmailConfig();
  };

  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it.each(table.accepted)("CFG-052 accepts %j", async (from) => {
    expect((await statusFor(from)).ok).toBe(true);
  });

  it.each(table.refused)("CFG-052 refuses %j", async (from) => {
    expect((await statusFor(from)).ok).toBe(false);
  });

  it.each(table.ascii_padded)("CFG-053 trims %j", async (from) => {
    expect(await statusFor(from)).toEqual({
      ok: true,
      from: "noreply@example.com",
    });
  });

  it.each(table.invisible)("CFG-053 refuses %j", async (from) => {
    expect((await statusFor(from)).ok).toBe(false);
  });
});
