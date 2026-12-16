import "../instrument.server";
import { wrapFetchWithSentry } from "@sentry/tanstackstart-react";
import handler, { createServerEntry } from "@tanstack/react-start/server-entry";
import { checkEmailConfig } from "@/lib/resend.server";
import {
  prepareRequestHeaders,
  withSecurityHeaders,
} from "@/lib/security-headers";
import { handleWellKnownOAuthRequest } from "@/lib/well-known-oauth.server";

/**
 * One-shot boot log: record which Postgres path the auth layer is using.
 */
let authDbSourceLogged = false;
const logAuthDbSource = () => {
  if (authDbSourceLogged) {
    return;
  }
  authDbSourceLogged = true;
  console.log(
    JSON.stringify({
      msg: "auth_db_source",
      source: "AUTH_DATABASE_URL",
    })
  );
};

/**
 * Report a mail setting that cannot send, once, when the server starts. The
 * answer is kept by the check, so a request never repeats it or fails for it:
 * the container healthcheck probes /login and must keep getting an answer. The
 * first email that is sent fails with the same message.
 */
const logEmailConfig = () => {
  const status = checkEmailConfig();
  if (!status.ok) {
    console.error(
      JSON.stringify({ msg: "email_config_invalid", error: status.message })
    );
  }
};

logEmailConfig();

export default createServerEntry(
  wrapFetchWithSentry({
    async fetch(request: Request) {
      logAuthDbSource();
      prepareRequestHeaders(request);
      const wellKnownResponse = await handleWellKnownOAuthRequest(request);
      const response = wellKnownResponse ?? (await handler.fetch(request));
      return withSecurityHeaders(response, request);
    },
  })
);
