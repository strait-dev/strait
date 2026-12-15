import { describe, expect, it } from "vitest";
import {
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
