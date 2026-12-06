/**
 * Plain-HTML email bodies for the dashboard's own mail: authentication,
 * organization invitations and deletion, and the in-app help forms.
 *
 * Every interpolated value is escaped. URLs are additionally restricted to
 * http and https so a crafted value cannot inject a script scheme.
 */

export type EmailContent = {
  html: string;
  text: string;
};

const HTML_ESCAPES: Record<string, string> = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&#39;",
};

const escapeHtml = (value: string): string =>
  value.replace(/[&<>"']/g, (char) => HTML_ESCAPES[char] ?? char);

const safeUrl = (value: string): string => {
  try {
    const parsed = new URL(value);
    if (parsed.protocol === "http:" || parsed.protocol === "https:") {
      return parsed.toString();
    }
  } catch {
    // Fall through to the empty link.
  }
  return "#";
};

type Row = { label: string; value: string };

type Layout = {
  heading: string;
  greeting?: string;
  paragraphs: string[];
  action?: { label: string; url: string };
  rows?: Row[];
};

const render = (layout: Layout): EmailContent => {
  const paragraphs = layout.paragraphs
    .map((p) => `<p style="margin:0 0 16px">${escapeHtml(p)}</p>`)
    .join("");
  const greeting = layout.greeting
    ? `<p style="margin:0 0 16px">${escapeHtml(layout.greeting)}</p>`
    : "";
  const action = layout.action
    ? `<p style="margin:24px 0"><a href="${escapeHtml(safeUrl(layout.action.url))}" style="background:#111;color:#fff;padding:10px 16px;border-radius:6px;text-decoration:none;display:inline-block">${escapeHtml(layout.action.label)}</a></p>`
    : "";
  const rows = layout.rows?.length
    ? `<table style="border-collapse:collapse;margin:16px 0">${layout.rows
        .map(
          (row) =>
            `<tr><td style="padding:4px 16px 4px 0;color:#555">${escapeHtml(row.label)}</td><td style="padding:4px 0">${escapeHtml(row.value)}</td></tr>`
        )
        .join("")}</table>`
    : "";

  const html = `<!doctype html><html><body style="font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;color:#111;line-height:1.5;max-width:560px;margin:0 auto;padding:24px"><h1 style="font-size:20px;margin:0 0 16px">${escapeHtml(layout.heading)}</h1>${greeting}${paragraphs}${rows}${action}</body></html>`;

  const text = [
    layout.heading,
    layout.greeting,
    ...layout.paragraphs,
    ...(layout.rows ?? []).map((row) => `${row.label}: ${row.value}`),
    layout.action ? `${layout.action.label}: ${layout.action.url}` : undefined,
  ]
    .filter((line): line is string => Boolean(line))
    .join("\n\n");

  return { html, text };
};

const hello = (name: string | null | undefined): string =>
  name ? `Hi ${name},` : "Hi,";

export const confirmAccountEmail = (input: {
  name?: string | null;
  url: string;
}): EmailContent =>
  render({
    heading: "Verify your email",
    greeting: hello(input.name),
    paragraphs: ["Confirm your email address to finish setting up Strait."],
    action: { label: "Verify email", url: input.url },
  });

export const resetPasswordEmail = (input: {
  name?: string | null;
  url: string;
}): EmailContent =>
  render({
    heading: "Reset your password",
    greeting: hello(input.name),
    paragraphs: [
      "Use the link below to choose a new password. If you did not ask for this, you can ignore this email.",
    ],
    action: { label: "Reset password", url: input.url },
  });

export const magicLinkEmail = (input: {
  email: string;
  url: string;
}): EmailContent =>
  render({
    heading: "Sign in to Strait",
    paragraphs: [
      `Use the link below to sign in as ${input.email}. If you did not ask for this, you can ignore this email.`,
    ],
    action: { label: "Sign in", url: input.url },
  });

export const organizationInviteEmail = (input: {
  name?: string | null;
  orgName: string;
  inviteLink: string;
}): EmailContent =>
  render({
    heading: `Join ${input.orgName} on Strait`,
    paragraphs: [
      `${input.name || "A teammate"} invited you to join ${input.orgName}.`,
    ],
    action: { label: "Accept invitation", url: input.inviteLink },
  });

export const organizationVerificationCodeEmail = (input: {
  name?: string | null;
  organizationName: string;
  verificationCode: string;
}): EmailContent =>
  render({
    heading: "Confirm organization deletion",
    greeting: hello(input.name),
    paragraphs: [
      `Enter this code to confirm deleting ${input.organizationName}. It expires in 5 minutes.`,
      input.verificationCode,
    ],
  });

export const organizationDeletedEmail = (input: {
  name?: string | null;
}): EmailContent =>
  render({
    heading: "Organization deleted",
    greeting: hello(input.name),
    paragraphs: ["Your organization was deleted."],
  });

type SenderDetails = {
  email: string;
  name?: string | null;
  date: string;
  createdAt: string;
  lastLogin: string;
};

const senderRows = (input: SenderDetails): Row[] => [
  { label: "From", value: `${input.name || "Unknown"} <${input.email}>` },
  { label: "Date", value: input.date },
  { label: "Account created", value: input.createdAt },
  { label: "Last login", value: input.lastLogin },
];

export const feedbackEmail = (
  input: SenderDetails & { subject: string; message: string }
): EmailContent =>
  render({
    heading: `Feedback: ${input.subject}`,
    paragraphs: [input.message],
    rows: senderRows(input),
  });

export const supportEmail = (
  input: SenderDetails & {
    subject: string;
    priority: string;
    environment: string;
    message: string;
    steps_to_reproduce: string;
    expected_result: string;
    actual_result: string;
  }
): EmailContent =>
  render({
    heading: `Support: ${input.subject}`,
    paragraphs: [
      input.message,
      `Steps to reproduce: ${input.steps_to_reproduce}`,
      `Expected result: ${input.expected_result}`,
      `Actual result: ${input.actual_result}`,
    ],
    rows: [
      ...senderRows(input),
      { label: "Priority", value: input.priority },
      { label: "Environment", value: input.environment },
    ],
  });
