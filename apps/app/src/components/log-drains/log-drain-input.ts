import type { CreateLogDrainInput } from "@/hooks/api/use-log-drains";

export type DrainType = CreateLogDrainInput["drain_type"];

export const DRAIN_TYPE_LABELS = {
  http: "HTTP endpoint",
  datadog: "Datadog",
  splunk: "Splunk",
} as const satisfies Record<DrainType, string>;

export type LogDrainForm = {
  name: string;
  type: DrainType;
  url: string;
  token: string;
};

export const EMPTY_FORM: LogDrainForm = {
  name: "",
  type: "http",
  url: "",
  token: "",
};

/** The call for the form, or what is missing from it. */
export function logDrainInput(
  form: LogDrainForm
): CreateLogDrainInput | { error: string } {
  const name = form.name.trim();
  const url = form.url.trim();
  const token = form.token.trim();
  if (!name) {
    return { error: "Enter a name." };
  }
  if (!url) {
    return { error: "Enter the endpoint URL." };
  }
  if (form.type !== "http" && !token) {
    return { error: `${DRAIN_TYPE_LABELS[form.type]} needs a token.` };
  }
  const authType = form.type === "http" ? "bearer" : "token";
  return {
    name,
    drain_type: form.type,
    endpoint_url: url,
    auth_type: token ? authType : "none",
    auth_config: token ? { token } : undefined,
  };
}
