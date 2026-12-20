import { describe, expect, it } from "vitest";
import {
  isRegisteredRedirect,
  redirectHost,
  scopesToShow,
} from "@/lib/oauth-consent";

const client = (redirectUris: string[], applicationType?: string) => ({
  applicationType,
  redirectUris,
});

describe("isRegisteredRedirect", () => {
  const app = client(["https://app.example.com/cb", "https://b.example.com/"]);

  it("knows each address that the client registered", () => {
    expect(isRegisteredRedirect(app, "https://app.example.com/cb")).toBe(true);
    expect(isRegisteredRedirect(app, "https://b.example.com/")).toBe(true);
  });

  it.each([
    "https://other.example/cb",
    "https://app.example.com/cb/",
    "https://app.example.com/cb?next=1",
    "https://app.example.com/cb#",
    "https://app.example.com:8443/cb",
    "https://app.example.com@other.example/cb",
    "http://app.example.com/cb",
    "not-a-url",
    "",
  ])("does not know %s", (requested) => {
    expect(isRegisteredRedirect(app, requested)).toBe(false);
  });

  it("knows no address of a client without any", () => {
    const uri = "https://app.example.com/cb";
    expect(isRegisteredRedirect(client([]), uri)).toBe(false);
    expect(isRegisteredRedirect({ redirectUris: null }, uri)).toBe(false);
  });

  it("refuses an address with a name or a fragment, also when registered", () => {
    for (const uri of ["https://a@b.example/cb", "https://b.example/cb#x"]) {
      expect(isRegisteredRedirect(client([uri]), uri)).toBe(false);
    }
  });

  it.each([
    ["http://127.0.0.1/cb", "http://127.0.0.1:53124/cb"],
    ["http://localhost:3000/cb", "http://localhost:53124/cb"],
    ["http://[::1]/cb", "http://[::1]:53124/cb"],
  ])("lets an app on the computer pick its port: %s", (registered, asked) => {
    expect(isRegisteredRedirect(client([registered], "native"), asked)).toBe(
      true
    );
    expect(isRegisteredRedirect(client([registered], "web"), asked)).toBe(
      false
    );
    expect(isRegisteredRedirect(client([registered]), `${asked}/other`)).toBe(
      false
    );
  });
});

describe("redirectHost", () => {
  it.each([
    ["https://app.example.com/cb", "app.example.com"],
    ["https://app.example.com:8443/cb", "app.example.com:8443"],
    ["http://127.0.0.1:53124/cb", "127.0.0.1:53124"],
    ["com.example.app:/cb", "com.example.app:"],
    ["example://callback", "example://callback"],
    ["https://\u0430pp.example.com/cb", "xn--pp-6kc.example.com"],
  ])("names where %s leads", (uri, host) => {
    expect(redirectHost(uri)).toBe(host);
  });
});

describe("scopesToShow", () => {
  it("keeps every scope", () => {
    const scopes = ["openid", "email", "offline_access", "jobs:read"];
    expect(scopesToShow(scopes, null)).toEqual(scopes);
  });

  it("adds what the app asks for as a single claim", () => {
    const claims = JSON.stringify({
      userinfo: { email: null, picture: { essential: true }, other: null },
    });
    expect(scopesToShow(["openid"], claims)).toEqual([
      "openid",
      "email",
      "profile",
      "other",
    ]);
  });
});
