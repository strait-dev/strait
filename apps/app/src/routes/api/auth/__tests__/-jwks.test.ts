// @vitest-environment node
import { generateKeyPairSync } from "node:crypto";
import { createLocalJWKSet, jwtVerify, SignJWT } from "jose";
import { afterEach, describe, expect, it, vi } from "vitest";
import { OIDC_ALGORITHM, OIDC_KEY_ID } from "@/lib/oauth-scopes";
import { getOIDCPrivateKey } from "@/lib/oidc-key.server";
import { Route } from "@/routes/api/auth/jwks";

const { captureException } = vi.hoisted(() => ({ captureException: vi.fn() }));
vi.mock("@/lib/sentry", () => ({ captureException }));

const PUBLIC_FIELDS = ["alg", "e", "kid", "kty", "n", "use"];

const { privateKey, publicKey } = generateKeyPairSync("rsa", {
  modulusLength: 2048,
});
const privatePem = privateKey
  .export({ type: "pkcs8", format: "pem" })
  .toString();
const publicPem = publicKey.export({ type: "spki", format: "pem" }).toString();

const getKeySet = async () => {
  const handlers = Route.options.server?.handlers as unknown as {
    GET: () => Response;
  };
  const response = handlers.GET();
  return { status: response.status, body: await response.json() };
};

afterEach(() => {
  vi.unstubAllEnvs();
  captureException.mockReset();
});

describe("the key set at /api/auth/jwks", () => {
  it.each([
    ["the private key", privatePem, ""],
    ["a private key on one line", privatePem.replaceAll("\n", " "), ""],
    ["only the public key", "", publicPem],
  ])("shows the public key, from %s", async (_from, secret, shared) => {
    vi.stubEnv("OIDC_PRIVATE_KEY_PEM", secret);
    vi.stubEnv("OIDC_PUBLIC_KEY_PEM", shared);

    const { status, body } = await getKeySet();

    expect(captureException).not.toHaveBeenCalled();
    expect(status).toBe(200);
    expect(body.keys).toHaveLength(1);
    // Nothing else: "d", "p", "q" and the like are the private key.
    expect(Object.keys(body.keys[0]).sort()).toEqual(PUBLIC_FIELDS);
  });

  it("verifies a token that the dashboard signed", async () => {
    vi.stubEnv("OIDC_PRIVATE_KEY_PEM", privatePem);
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: OIDC_ALGORITHM, kid: OIDC_KEY_ID })
      .setSubject("user-ana")
      .sign(await getOIDCPrivateKey());

    const { body } = await getKeySet();

    const { payload } = await jwtVerify(token, createLocalJWKSet(body));
    expect(payload.sub).toBe("user-ana");
  });

  it("is empty when no key is configured", async () => {
    vi.stubEnv("OIDC_PRIVATE_KEY_PEM", "");
    vi.stubEnv("OIDC_PUBLIC_KEY_PEM", "");

    expect(await getKeySet()).toEqual({ status: 200, body: { keys: [] } });
  });

  it("is an error when the key cannot be read", async () => {
    vi.stubEnv("OIDC_PRIVATE_KEY_PEM", "not a key");

    const { status, body } = await getKeySet();

    expect(status).toBe(500);
    expect(body).toEqual({ keys: [] });
  });
});
