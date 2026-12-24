import { useEffect, useState } from "react";
import { formatMillis } from "@/lib/format";

const SECOND = 1000;
const MINUTE = 60 * SECOND;

/** Whole seconds, because a tenth that changes once a second is noise. */
export function formatElapsed(ms: number): string {
  const elapsed = Math.max(ms, 0);
  return elapsed < MINUTE
    ? `${Math.floor(elapsed / SECOND)}s`
    : formatMillis(elapsed);
}

/** How long a run has been running, counted up each second. */
export function RunningFor({ since }: { since: string }) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), SECOND);
    return () => clearInterval(timer);
  }, []);
  return (
    <span suppressHydrationWarning>
      {formatElapsed(now - new Date(since).getTime())}
    </span>
  );
}
