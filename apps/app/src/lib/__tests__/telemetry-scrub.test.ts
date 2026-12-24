import { describe, expect, it } from "vitest";
import {
  isSensitiveUrl,
  scrubPostHogEvent,
  scrubSensitiveText,
  scrubSensitiveUrl,
} from "../telemetry-scrub";

describe("telemetry URL scrubbing", () => {
  it("redacts token query parameters and token-bearing paths", () => {
    expect(
      scrubSensitiveUrl(
        "https://app.strait.dev/reset-password?token=secret&next=/app"
      )
    ).toBe(
      "https://app.strait.dev/reset-password?token=%5BFiltered%5D&next=%2Fapp"
    );
    expect(scrubSensitiveUrl("/invitation/abc123?error=none")).toBe(
      "/invitation/[Filtered]?error=none"
    );
    expect(scrubSensitiveUrl("/verify-email/abc123")).toBe(
      "/verify-email/[Filtered]"
    );
    expect(
      scrubSensitiveText("GET /api/auth/magic-link/verify?token=secret")
    ).toBe("GET /api/auth/magic-link/verify?token=[Filtered]");
  });
});

describe("addresses that hold a secret", () => {
  it.each([
    ["/reset-password?token=secret", "/reset-password?token=%5BFiltered%5D"],
    [
      "/login?redirect=%2Finvitation%2Fsecret",
      "/login?redirect=%2Finvitation%2F%5BFiltered%5D",
    ],
    [
      "/login?redirect=%2Fdevice%3Fcode%3Dsecret",
      "/login?redirect=%2Fdevice%3Fcode%3D%255BFiltered%255D",
    ],
    [
      "/api/auth/reset-password/secret?callbackURL=%2Flogin",
      "/api/auth/reset-password/[Filtered]?callbackURL=%2Flogin",
    ],
  ])("hides the secret of %s", (url, scrubbed) => {
    expect(isSensitiveUrl(url)).toBe(true);
    expect(scrubSensitiveUrl(url)).toBe(scrubbed);
  });

  it.each([
    "/app/runs?status=failed&page=2",
    "/login?redirect=%2Fapp%2Fruns",
    "/reset-password",
    "/invitation/$id",
  ])("leaves %s as it is", (url) => {
    expect(isSensitiveUrl(url)).toBe(false);
    expect(scrubSensitiveUrl(url)).toBe(url);
  });

  it("hides a secret path inside a longer text", () => {
    expect(scrubSensitiveText("GET /invitation/secret failed")).toBe(
      "GET /invitation/[Filtered] failed"
    );
  });
});

describe("scrubPostHogEvent", () => {
  it("scrubs pageview URLs, keeps the PostHog ingest token", () => {
    const event = scrubPostHogEvent({
      event: "$pageview",
      properties: {
        token: "ph_project_token",
        $current_url: "https://app.strait.dev/verify-email?token=secret",
        $referrer: "https://app.strait.dev/oauth/consent?code=abc&state=xyz",
        $pathname: "/invitation/invite-id",
        nested: { href: "/reset-password?token=secret" },
      },
    });

    expect(event?.properties).toEqual({
      token: "ph_project_token",
      $current_url: "https://app.strait.dev/verify-email?token=%5BFiltered%5D",
      $referrer:
        "https://app.strait.dev/oauth/consent?code=%5BFiltered%5D&state=%5BFiltered%5D",
      $pathname: "/invitation/[Filtered]",
      nested: { href: "/reset-password?token=%5BFiltered%5D" },
    });
  });
});
