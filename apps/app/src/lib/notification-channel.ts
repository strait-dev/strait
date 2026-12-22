import type { ApiRequestBody } from "@/lib/api/operations";

/** What a channel sends to, and the one thing that each kind asks for. */
export const CHANNEL_TYPES = {
  slack: {
    label: "Slack",
    field: "webhook_url",
    asks: "Incoming webhook URL",
    example: "https://hooks.slack.com/services/...",
  },
  discord: {
    label: "Discord",
    field: "webhook_url",
    asks: "Webhook URL",
    example: "https://discord.com/api/webhooks/...",
  },
  email: {
    label: "Email",
    field: "to",
    asks: "Email address",
    example: "oncall@example.com",
  },
  pagerduty: {
    label: "PagerDuty",
    field: "routing_key",
    asks: "Integration key",
    example: "32 letters and digits",
  },
  webhook: {
    label: "Webhook",
    field: "url",
    asks: "URL",
    example: "https://example.com/strait-alerts",
  },
} as const;

export type ChannelType = keyof typeof CHANNEL_TYPES;

export type NewChannel = Pick<
  ApiRequestBody<"POST", "/v2/notification-channels">,
  "channel_type" | "name"
> & { config: Record<string, string> };

export type ChannelForm = {
  name: string;
  type: ChannelType;
  address: string;
  /** Signs what a webhook channel sends. */
  secret: string;
};

/** The call for the form, or what is missing from it. */
export function newChannel(form: ChannelForm): NewChannel | { error: string } {
  const name = form.name.trim();
  const address = form.address.trim();
  const secret = form.secret.trim();
  const { asks, field } = CHANNEL_TYPES[form.type];
  if (!name) {
    return { error: "Enter a name." };
  }
  if (!address) {
    return { error: `${asks} is missing.` };
  }
  return {
    name,
    channel_type: form.type,
    config: {
      [field]: address,
      ...(form.type === "webhook" && secret ? { secret } : {}),
    },
  };
}
