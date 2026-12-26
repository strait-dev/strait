import { createFileRoute } from "@tanstack/react-router";
import { liveUpdatesResponse } from "@/lib/live-updates.server";

export const Route = createFileRoute("/api/live")({
  server: {
    handlers: {
      GET: ({ request }) => liveUpdatesResponse(request),
    },
  },
});
