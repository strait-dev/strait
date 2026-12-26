import type { AnyRouter } from "@tanstack/react-router";
import { scrubSentryRecording } from "./sentry-scrub";
import { isSensitiveUrl } from "./telemetry-scrub";

export const REPLAY_OPTIONS = {
  maskAllText: true,
  blockAllMedia: true,
  beforeAddRecordingEvent: scrubSentryRecording,
};

type ReplayParts = {
  /** Adds the integration to the running SDK, which starts the recording. */
  add: () => void;
  stop: () => void;
};

/**
 * Records a visit, but never a page whose address holds a secret. Sentry writes
 * the address into each picture of the page, where no callback can change it,
 * and the links of such a page often repeat the secret.
 *
 * The recording starts on the first page with a safe address. It ends before a
 * page with a secret opens, and stays off until the next full page load.
 */
export function recordSafePages(
  router: Pick<AnyRouter, "subscribe">,
  { add, stop }: ReplayParts
) {
  let state: "waiting" | "recording" | "ended" = "waiting";
  const start = () => {
    if (state === "waiting" && !isSensitiveUrl(window.location.href)) {
      state = "recording";
      add();
    }
  };
  start();
  router.subscribe("onResolved", start);
  router.subscribe("onBeforeNavigate", ({ toLocation }) => {
    if (state === "recording" && isSensitiveUrl(toLocation.href)) {
      state = "ended";
      stop();
    }
  });
}
