/**
 * The private key the dashboard signs tokens with. `/api/auth/jwks` publishes
 * its public half, which the Strait API verifies against.
 */
import { importPKCS8 } from "jose";
import { OIDC_ALGORITHM } from "@/lib/oauth-scopes";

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
