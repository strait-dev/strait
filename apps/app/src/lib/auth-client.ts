import { passkeyClient } from "@better-auth/passkey/client";
import {
  magicLinkClient,
  oneTapClient,
  organizationClient,
  twoFactorClient,
} from "better-auth/client/plugins";
import { createAuthClient } from "better-auth/react";
import { forgetSession } from "@/lib/auth-handler";

const googleClientId = import.meta.env.VITE_GOOGLE_CLIENT_ID as
  | string
  | undefined;

/**
 * Better Auth client for browser-side authentication.
 * Handles: sign in/out, social auth, session management,
 * magic link, passkey, Google One Tap.
 */
export const authClient = createAuthClient({
  // It runs before the `onSuccess` of a call, which may open the next page.
  fetchOptions: { onResponse: forgetSession },
  plugins: [
    organizationClient(),
    passkeyClient(),
    magicLinkClient(),
    twoFactorClient(),
    ...(googleClientId ? [oneTapClient({ clientId: googleClientId })] : []),
  ],
});
