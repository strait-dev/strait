import { describe, expect, it } from "vitest";
import {
  CLIENT_IP_HEADER,
  dashboardContentSecurityPolicy,
  prepareRequestHeaders,
  withSecurityHeaders,
} from "../security-headers";

describe("dashboard security headers", () => {
  it("adds browser hardening and a framing CSP", () => {
    const request = new Request("http://app.test/login");
    const response = withSecurityHeaders(
      new Response("<html></html>", {
        headers: {
          "Content-Type": "text/html; charset=utf-8",
          Server: "node",
          "X-Powered-By": "express",
          "X-AspNet-Version": "4.0",
        },
      }),
      request
    );

    expect(response.headers.get("X-Content-Type-Options")).toBe("nosniff");
    expect(response.headers.get("X-Frame-Options")).toBe("DENY");
    expect(response.headers.get("Referrer-Policy")).toBe("no-referrer");
    expect(response.headers.get("Cross-Origin-Opener-Policy")).toBe(
      "same-origin"
    );
    expect(response.headers.get("Cross-Origin-Resource-Policy")).toBe(
      "same-origin"
    );
    expect(response.headers.get("Permissions-Policy")).toContain("camera=()");
    expect(response.headers.get("Content-Security-Policy")).toContain(
      "frame-ancestors 'none'"
    );
    expect(response.headers.get("Content-Security-Policy")).toContain(
      "object-src 'none'"
    );
    expect(response.headers.get("Cache-Control")).toBe("no-store");
    expect(response.headers.get("Server")).toBeNull();
    expect(response.headers.get("X-Powered-By")).toBeNull();
    expect(response.headers.get("X-AspNet-Version")).toBeNull();
    expect(response.headers.get("Strict-Transport-Security")).toBeNull();
  });

  it("leaves explicit cache headers and static asset caching alone", () => {
    const request = new Request("http://app.test/assets/app.js");
    const response = withSecurityHeaders(
      new Response("console.log('ok')", {
        headers: {
          "Content-Type": "text/javascript",
          "Cache-Control": "public, max-age=31536000, immutable",
        },
      }),
      request
    );

    expect(response.headers.get("Cache-Control")).toBe(
      "public, max-age=31536000, immutable"
    );
    expect(response.headers.get("Pragma")).toBeNull();
  });

  it("sets HSTS when the public origin is HTTPS", () => {
    const previous = process.env.BETTER_AUTH_URL;
    process.env.BETTER_AUTH_URL = "https://dashboard.example.com";
    try {
      const response = withSecurityHeaders(
        new Response("{}", { headers: { "Content-Type": "application/json" } }),
        new Request("http://internal:3000/api/auth/session")
      );
      expect(response.headers.get("Strict-Transport-Security")).toBe(
        "max-age=63072000; includeSubDomains"
      );
    } finally {
      if (previous === undefined) {
        delete process.env.BETTER_AUTH_URL;
      } else {
        process.env.BETTER_AUTH_URL = previous;
      }
    }
  });

  it("keeps WebSocket sources out of the production CSP", () => {
    expect(dashboardContentSecurityPolicy(false)).not.toContain("ws:");
    expect(dashboardContentSecurityPolicy(true)).toContain("ws:");
  });
});

describe("prepareRequestHeaders", () => {
  it("drops spoofed forwarding headers and uses the socket peer address", () => {
    const request = new Request("http://app.test/api/auth/sign-in/email", {
      method: "POST",
      headers: {
        "X-Forwarded-For": "203.0.113.9",
        "X-Strait-Client-IP": "198.51.100.7",
      },
    });
    Object.defineProperty(request, "ip", { value: "192.0.2.10" });

    prepareRequestHeaders(request);

    expect(request.headers.get("x-forwarded-for")).toBeNull();
    expect(request.headers.get(CLIENT_IP_HEADER)).toBe("192.0.2.10");
  });

  it("removes client-supplied trusted address headers when no peer exists", () => {
    const request = new Request("http://app.test/login", {
      headers: {
        "X-Forwarded-For": "203.0.113.9",
        "X-Strait-Client-IP": "198.51.100.7",
      },
    });

    prepareRequestHeaders(request);

    expect(request.headers.get("x-forwarded-for")).toBeNull();
    expect(request.headers.get(CLIENT_IP_HEADER)).toBeNull();
  });
});
