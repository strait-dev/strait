import * as Sentry from "@sentry/tanstackstart-react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { recordSafePages } from "../sentry-replay";
import {
  scrubSentryEvent,
  scrubSentryPageAddress,
  scrubSentryRecording,
  scrubSentrySpan,
} from "../sentry-scrub";

type Handler = (event: { toLocation: { href: string } }) => void;

function visit(first: string) {
  window.history.replaceState(null, "", first);
  const handlers = new Map<string, Handler>();
  const add = vi.fn();
  const stop = vi.fn();
  recordSafePages(
    {
      subscribe: ((name: string, handler: Handler) => {
        handlers.set(name, handler);
        return () => handlers.delete(name);
      }) as Parameters<typeof recordSafePages>[0]["subscribe"],
    },
    { add, stop }
  );
  const open = (href: string) => {
    const event = { toLocation: { href } };
    handlers.get("onBeforeNavigate")?.(event);
    const stoppedFirst = window.location.href;
    window.history.replaceState(null, "", href);
    handlers.get("onResolved")?.(event);
    return stoppedFirst;
  };
  return { add, stop, open };
}

describe("recordSafePages", () => {
  afterEach(() => window.history.replaceState(null, "", "/"));

  it("records a visit that starts on a safe page", () => {
    const { add, stop, open } = visit("/app");
    open("/app/runs");
    expect(add).toHaveBeenCalledTimes(1);
    expect(stop).not.toHaveBeenCalled();
  });

  it("waits until the visitor leaves a page with a token", () => {
    const { add, open } = visit("/reset-password?token=secret");
    expect(add).not.toHaveBeenCalled();
    open("/login");
    expect(add).toHaveBeenCalledTimes(1);
  });

  it("ends before a page with a secret opens, and stays off", () => {
    const { add, stop, open } = visit("/app");
    open("/invitation/secret");
    expect(stop).toHaveBeenCalledTimes(1);
    open("/app");
    expect(add).toHaveBeenCalledTimes(1);
  });
});

describe("what Sentry sends", () => {
  it("hides the addresses in a recording, its events and its feedback", () => {
    const url = "https://app.strait.dev/reset-password?token=secret";
    const sent = [
      scrubSentryPageAddress({
        urls: [url],
        request: { url, headers: { Referer: url } },
        contexts: { feedback: { url, contact_email: "person@example.com" } },
      } as Sentry.Event),
      scrubSentryRecording({
        data: {
          tag: "performanceSpan",
          payload: { description: url, data: { previous: url } },
        },
      }),
    ];
    expect(JSON.stringify(sent)).not.toContain("secret");
    // A person who leaves feedback wants an answer.
    expect(sent[0]).toMatchObject({
      contexts: { feedback: { contact_email: "person@example.com" } },
    });
  });

  it("hides the address of a trace that the SDK sends", async () => {
    const url = "https://app.strait.dev/reset-password?token=secret";
    const envelopes: unknown[] = [];
    Sentry.init({
      dsn: "https://key@sentry.invalid/1",
      tracesSampleRate: 1,
      beforeSendTransaction: scrubSentryEvent,
      beforeSendSpan: scrubSentrySpan,
      transport: () => ({
        send: (envelope: unknown) => {
          envelopes.push(envelope);
          return Promise.resolve({});
        },
        flush: () => Promise.resolve(true),
      }),
    });
    Sentry.startSpan(
      {
        name: url,
        attributes: {
          "url.full": url,
          "http.query": "?token=secret",
          "sentry.source": "url",
        },
      },
      () => Sentry.startSpan({ name: `GET ${url}` }, () => undefined)
    );
    await Sentry.flush();

    const sent = JSON.stringify(envelopes);
    expect(sent).toContain("reset-password");
    expect(sent).not.toContain("secret");
  });
});
