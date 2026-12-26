/**
 * The key the dashboard signs tokens with, and its public half, which
 * `/api/auth/jwks` publishes and the Strait API verifies against.
 */
import { createPrivateKey, createPublicKey, type KeyObject } from "node:crypto";
import { importPKCS8, type JWK } from "jose";
import { OIDC_ALGORITHM, OIDC_KEY_ID } from "@/lib/oauth-scopes";

const PEM_ARMOR = /-----(?:BEGIN|END) [A-Z ]+-----|\s/g;

let privateKeyPromise: Promise<CryptoKey> | null = null;

/**
 * Importing a PEM is CPU work, so it happens once. A failed import is not
 * cached, so the next call retries.
 */
export const getOIDCPrivateKey = (): Promise<CryptoKey> => {
  if (!privateKeyPromise) {
    privateKeyPromise = importPKCS8(
      process.env.OIDC_PRIVATE_KEY_PEM as string,
      OIDC_ALGORITHM
    ).catch((err) => {
      privateKeyPromise = null;
      throw err;
    });
  }
  return privateKeyPromise;
};

/** Reads a PEM with or without its line breaks, as `jose` does. */
const derOf = (pem: string): Buffer =>
  Buffer.from(pem.replace(PEM_ARMOR, ""), "base64");

const readPublicKey = (): KeyObject | null => {
  const { OIDC_PRIVATE_KEY_PEM, OIDC_PUBLIC_KEY_PEM } = process.env;
  if (OIDC_PRIVATE_KEY_PEM) {
    // The public key is derived from the private one. The private one itself is
    // never exported, so none of its parts can reach the answer.
    return createPublicKey(
      createPrivateKey({
        key: derOf(OIDC_PRIVATE_KEY_PEM),
        format: "der",
        type: "pkcs8",
      })
    );
  }
  if (OIDC_PUBLIC_KEY_PEM) {
    return createPublicKey({
      key: derOf(OIDC_PUBLIC_KEY_PEM),
      format: "der",
      type: "spki",
    });
  }
  return null;
};

/** The key that verifies the tokens of the dashboard, or null without one. */
export const getOIDCPublicJWK = (): JWK | null => {
  const publicKey = readPublicKey();
  return (
    publicKey && {
      ...(publicKey.export({ format: "jwk" }) as JWK),
      alg: OIDC_ALGORITHM,
      use: "sig",
      kid: OIDC_KEY_ID,
    }
  );
};
