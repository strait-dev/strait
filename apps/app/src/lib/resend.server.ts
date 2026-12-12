import { Resend } from "resend";
import {
  appendLocalEmail,
  shouldUseLocalEmailOutbox,
} from "@/lib/local-email-outbox.server";

/**
 * The key the self-host stack passes when the operator has not set one. It
 * lets the dashboard start, but it is not a working Resend key. This is the one
 * place the value is defined: `docker-compose.selfhost.yml` repeats it as the
 * default of `RESEND_API_KEY`, and a test in `resend.server.test.ts` fails when
 * the two differ.
 */
export const SELFHOST_PLACEHOLDER_KEY = "re_selfhost_placeholder";

/** Used only when mail never leaves the machine (the local outbox). */
const LOCAL_OUTBOX_FROM = "noreply@localhost";

// The form of RESEND_FROM_EMAIL: a bare addr-spec, alone or in angle brackets
// after an optional display name. Both parts of the address are dot-atoms of
// RFC 5322 (with the UTF-8 of RFC 6532) and the domain has a dot. The display
// name is words or quoted strings; comments, quoted local parts and domain
// literals are refused. Only ASCII whitespace around the value is trimmed, and
// a control or format character anywhere refuses it: Go and JavaScript disagree
// on which of those a trim removes, and none of them can be seen. The server
// checks the same setting with the same rule
// (apps/strait/internal/config), and both are tested against
// apps/strait/internal/config/testdata/from_addresses.json.
const ASCII_PADDING = /^[ \t\n\v\f\r]+|[ \t\n\v\f\r]+$/g;
// The byte order mark, NEL, zero width characters, and the other control and
// format characters, with the Unicode line and paragraph separators.
const INVISIBLE = /(?!\t)[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u;
const ATEXT = "(?:[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]|[^\\p{ASCII}\\p{Z}])";
const QUOTED = String.raw`"(?:[ \t!#-\[\]-~]|\P{ASCII}|\\[ \t!-~])*"`;
const NAME = `(?:${QUOTED}|${ATEXT}|[. \t\\p{Zs}])*`;
const LABEL = `${ATEXT}+`;
const ADDRESS = `${LABEL}(?:\\.${LABEL})*@${LABEL}(?:\\.${LABEL})+`;
const FROM_PATTERN = new RegExp(`^(?:${ADDRESS}|${NAME}<${ADDRESS}>)$`, "u");

const isFromAddress = (from: string): boolean =>
  !INVISIBLE.test(from) && FROM_PATTERN.test(from);

/**
 * True when the dashboard is set up to send real mail through Resend.
 */
function isEmailConfigured(): boolean {
  return (
    !shouldUseLocalEmailOutbox() &&
    process.env.RESEND_API_KEY !== SELFHOST_PLACEHOLDER_KEY
  );
}

/**
 * The from address for every email the dashboard sends. This is the only place
 * that reads `RESEND_FROM_EMAIL`. There is no default address: when real
 * mail is configured and the setting is missing, this throws instead of
 * sending from a domain the operator does not own.
 */
function getFromEmail(): string {
  const from = process.env.RESEND_FROM_EMAIL?.replace(ASCII_PADDING, "");
  if (from) {
    if (isEmailConfigured() && !isFromAddress(from)) {
      throw new Error(
        "RESEND_FROM_EMAIL must be an address like noreply@example.com or Name <noreply@example.com>."
      );
    }
    return from;
  }
  if (isEmailConfigured()) {
    throw new Error(
      "RESEND_FROM_EMAIL is required when RESEND_API_KEY is set. Set it to an address on a domain verified in your Resend account."
    );
  }
  return LOCAL_OUTBOX_FROM;
}

export type EmailConfigStatus =
  | { ok: true; from: string }
  | { ok: false; message: string };

let emailConfigStatus: EmailConfigStatus | null = null;

/**
 * Whether the mail setting can send. It is worked out once, when the server
 * starts, and the answer is kept: a request never re-checks it or throws for
 * it, so the health probe keeps answering. A setting that cannot send makes
 * `sendEmail` throw the same message.
 */
export function checkEmailConfig(): EmailConfigStatus {
  if (!emailConfigStatus) {
    try {
      emailConfigStatus = { ok: true, from: getFromEmail() };
    } catch (error) {
      emailConfigStatus = {
        ok: false,
        message: error instanceof Error ? error.message : String(error),
      };
    }
  }
  return emailConfigStatus;
}

/**
 * Lazily initialized Resend client singleton.
 *
 * Initialization is deferred so tests and deployments can inject env before
 * the first request.
 */
let _resend: Resend | null = null;

function getResend(): Resend {
  if (!_resend) {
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

export type EmailMessage = {
  to: string | string[];
  subject: string;
  html: string;
  text?: string;
};

/**
 * Sends one email from the operator's from address. Every email the dashboard
 * sends goes through here, so no caller reads or passes the from address.
 * Throws, naming the setting, when real mail is configured without a usable
 * from address.
 */
export function sendEmail(message: EmailMessage) {
  const status = checkEmailConfig();
  if (!status.ok) {
    return Promise.reject(new Error(status.message));
  }
  return getResend().emails.send({ from: status.from, ...message });
}
