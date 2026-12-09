import { Resend } from "resend";
import {
  appendLocalEmail,
  shouldUseLocalEmailOutbox,
} from "@/lib/local-email-outbox.server";

/**
 * Lazily initialized Resend client singleton.
 *
 * Initialization is deferred so tests and deployments can inject env before
 * the first request.
 */
let _resend: Resend | null = null;

/**
 * The key the self-host stack passes when the operator has not set one. It
 * lets the dashboard start, but it is not a working Resend key.
 */
const SELFHOST_PLACEHOLDER_KEY = "re_selfhost_placeholder";

/** Used only when mail never leaves the machine (the local outbox). */
const LOCAL_OUTBOX_FROM = "noreply@localhost";

/**
 * True when the dashboard is set up to send real mail through Resend.
 */
export function isEmailConfigured(): boolean {
  return (
    !shouldUseLocalEmailOutbox() &&
    process.env.RESEND_API_KEY !== SELFHOST_PLACEHOLDER_KEY
  );
}

/**
 * The from address for every email the dashboard sends. This is the only place
 * that reads `RESEND_SUPPORT_EMAIL`. There is no default address: when real
 * mail is configured and the setting is missing, this throws instead of
 * sending from a domain the operator does not own.
 */
export function getFromEmail(): string {
  const from = process.env.RESEND_SUPPORT_EMAIL?.trim();
  if (from) {
    return from;
  }
  if (isEmailConfigured()) {
    throw new Error(
      "RESEND_SUPPORT_EMAIL is required when RESEND_API_KEY is set. Set it to an address on a domain verified in your Resend account."
    );
  }
  return LOCAL_OUTBOX_FROM;
}

export function getResend(): Resend {
  if (!_resend) {
    // Fail when the client is built, before any mail is attempted.
    getFromEmail();
    if (shouldUseLocalEmailOutbox()) {
      _resend = {
        emails: {
          send: (message) => {
            const email = appendLocalEmail({
              from: message.from,
              to: message.to,
              subject: message.subject,
              html: message.html,
            });

            return Promise.resolve({ data: { id: email.id }, error: null });
          },
        },
      } as Resend;
      return _resend;
    }

    _resend = new Resend(process.env.RESEND_API_KEY);
  }
  return _resend;
}
