import { formatElapsed } from "@/components/run-history/history";
import { useNow } from "@/components/run-history/use-now";

/** How long a run has been running, counted up each second. */
export function RunningFor({ since }: { since: string }) {
  const now = useNow(true);
  return (
    <span suppressHydrationWarning>
      {formatElapsed(Math.max(now - new Date(since).getTime(), 0))}
    </span>
  );
}
