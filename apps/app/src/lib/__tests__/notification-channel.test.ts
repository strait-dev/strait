import { describe, expect, it } from "vitest";
import {
  CHANNEL_TYPES,
  type ChannelForm,
  type ChannelType,
  newChannel,
} from "@/lib/notification-channel";

const form = (fields: Partial<ChannelForm>): ChannelForm => ({
  name: "On call",
  type: "slack",
  address: "https://hooks.slack.com/services/T0/B0/x",
  secret: "",
  ...fields,
});

describe("newChannel", () => {
  it.each<[ChannelType, string]>([
    ["slack", "webhook_url"],
    ["discord", "webhook_url"],
    ["email", "to"],
    ["pagerduty", "routing_key"],
    ["webhook", "url"],
  ])("puts the address of a %s channel in %s", (type, field) => {
    expect(newChannel(form({ type, address: " there " }))).toEqual({
      name: "On call",
      channel_type: type,
      config: { [field]: "there" },
    });
  });

  it("sends a signing secret for a webhook only", () => {
    const secret = "s3cret";

    expect(newChannel(form({ type: "webhook", secret }))).toMatchObject({
      config: { secret },
    });
    expect(newChannel(form({ type: "slack", secret }))).not.toHaveProperty(
      "config.secret"
    );
  });

  it("says what is missing", () => {
    expect(newChannel(form({ name: " " }))).toEqual({ error: "Enter a name." });
    expect(newChannel(form({ type: "pagerduty", address: "" }))).toEqual({
      error: `${CHANNEL_TYPES.pagerduty.asks} is missing.`,
    });
  });
});
