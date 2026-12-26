import { describe, expect, it, vi } from "vitest";

vi.mock("@/lib/auth.server", () => ({
  getAuth: async () => ({
    api: {
      getOAuthServerConfig: async () => ({ issuer: "https://api.strait.dev" }),
      getOpenIdConfig: async () => ({
        issuer: "https://api.strait.dev",
        jwks_uri: "https://api.strait.dev/api/auth/jwks",
      }),
    },
  }),
}));

vi.stubEnv("OAUTH_APPS_ENABLED", "true");

import {
  handleWellKnownOAuthRequest,
  isWellKnownOAuthRequest,
} from "../well-known-oauth.server";

describe("well-known OAuth metadata", () => {
  it("detects well-known metadata requests", () => {
    expect(
      isWellKnownOAuthRequest(
        new Request("https://app.strait.dev/.well-known/openid-configuration")
      )
    ).toBe(true);
    expect(
      isWellKnownOAuthRequest(new Request("https://app.strait.dev/app"))
    ).toBe(false);
  });

  it("serves OAuth authorization server metadata", async () => {
    const response = await handleWellKnownOAuthRequest(
      new Request(
        "https://app.strait.dev/.well-known/oauth-authorization-server"
      )
    );

    expect(response?.status).toBe(200);
    await expect(response?.json()).resolves.toEqual({
      issuer: "https://api.strait.dev",
    });
  });

  it("serves issuer-path OAuth metadata aliases required by Better Auth", async () => {
    await expect(
      handleWellKnownOAuthRequest(
        new Request(
          "https://app.strait.dev/.well-known/oauth-authorization-server/api/auth"
        )
      ).then((response) => response?.json())
    ).resolves.toEqual({
      issuer: "https://api.strait.dev",
    });

    await expect(
      handleWellKnownOAuthRequest(
        new Request(
          "https://app.strait.dev/api/auth/.well-known/openid-configuration"
        )
      ).then((response) => response?.json())
    ).resolves.toEqual({
      issuer: "https://api.strait.dev",
      jwks_uri: "https://api.strait.dev/api/auth/jwks",
    });
  });

  it("allows CORS preflight requests", async () => {
    const response = await handleWellKnownOAuthRequest(
      new Request("https://app.strait.dev/.well-known/openid-configuration", {
        method: "OPTIONS",
      })
    );

    expect(response?.status).toBe(204);
    expect(response?.headers.get("access-control-allow-origin")).toBe("*");
  });

  it("leaves every path to the app while apps are off", async () => {
    vi.stubEnv("OAUTH_APPS_ENABLED", "");
    for (const path of [
      "/.well-known/oauth-authorization-server",
      "/.well-known/openid-configuration",
      "/api/auth/.well-known/openid-configuration",
    ]) {
      const request = new Request(`https://app.strait.dev${path}`);
      expect(isWellKnownOAuthRequest(request)).toBe(false);
      expect(await handleWellKnownOAuthRequest(request)).toBeNull();
    }
    vi.stubEnv("OAUTH_APPS_ENABLED", "true");
  });
});
