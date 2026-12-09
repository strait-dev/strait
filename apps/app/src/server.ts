import "../instrument.server";
import { wrapFetchWithSentry } from "@sentry/tanstackstart-react";
import handler, { createServerEntry } from "@tanstack/react-start/server-entry";
import { getFromEmail } from "@/lib/resend.server";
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
 * Refuse to serve when real mail is configured without a from address, so the
 * misconfiguration shows up at once instead of at the first sign-up email.
 */
let emailConfigChecked = false;
const assertEmailConfig = () => {
  if (emailConfigChecked) {
    return;
  }
  try {
    getFromEmail();
  } catch (error) {
    console.error(
      JSON.stringify({
        msg: "email_config_invalid",
        error: error instanceof Error ? error.message : String(error),
      })
    );
    throw error;
  }
  emailConfigChecked = true;
};

export default createServerEntry(
  wrapFetchWithSentry({
    async fetch(request: Request) {
      logAuthDbSource();
      assertEmailConfig();
      const wellKnownResponse = await handleWellKnownOAuthRequest(request);
      if (wellKnownResponse) {
        return wellKnownResponse;
      }
      return handler.fetch(request);
    },
  })
);
