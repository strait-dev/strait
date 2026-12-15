"use client";

import {
  createContext,
  type ReactNode,
  use,
  useEffect,
  useRef,
  useState,
} from "react";
import { setPostHog } from "@/lib/analytics";
import { scrubPostHogEvent } from "@/lib/telemetry-scrub";

type PostHogInstance = typeof import("posthog-js").default;

const PostHogContext = createContext<PostHogInstance | null>(null);

const loadPostHog = () => import("posthog-js");

type PostHogProviderProps = {
  children: ReactNode;
};

export const PostHogProvider = ({ children }: PostHogProviderProps) => {
  const [client, setClient] = useState<PostHogInstance | null>(null);
  const initRef = useRef(false);

  useEffect(() => {
    if (initRef.current) {
      return;
    }
    initRef.current = true;

    const key = import.meta.env.VITE_POSTHOG_KEY;
    if (!key) {
      return;
    }

    const host = import.meta.env.VITE_POSTHOG_HOST;
    const isDevelopment = import.meta.env.DEV;

    loadPostHog()
      .then(({ default: posthog }) => {
        if (!posthog.__loaded) {
          posthog.init(key, {
            api_host: host || "https://us.i.posthog.com",
            person_profiles: "identified_only",
            capture_pageview: isDevelopment ? false : "history_change",
            capture_pageleave: !isDevelopment,
            autocapture: !isDevelopment,
            mask_all_text: true,
            mask_all_element_attributes: true,
            mask_personal_data_properties: true,
            custom_personal_data_properties: [
              "token",
              "code",
              "state",
              "invitation",
              "invitation_id",
              "sig",
              "email",
            ],
            // Session replay records customer run payloads, logs, and secrets
            // shown in the dashboard, so it stays off even in production.
            disable_session_recording: true,
            before_send: scrubPostHogEvent,
          });
        }
        setPostHog(posthog);
        setClient(posthog);
      })
      .catch((error: unknown) => {
        console.error("Failed to load PostHog:", error);
      });
  }, []);

  return (
    <PostHogContext.Provider value={client}>{children}</PostHogContext.Provider>
  );
};

export const usePostHog = (): PostHogInstance | null => use(PostHogContext);
