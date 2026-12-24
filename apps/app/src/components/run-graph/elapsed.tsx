import { useEffect, useState } from "react";
import { formatMillis } from "@/lib/format";
import type { GraphNode } from "./model";
import { tookMillis } from "./words";

const SECOND_MS = 1000;

/** The time, moving once a second while `moving`. Undefined until the page is in the browser. */
export function useNow(moving: boolean): number | undefined {
  const [now, setNow] = useState<number>();
  useEffect(() => {
    setNow(Date.now());
    if (!moving) {
      return;
    }
    const timer = setInterval(() => setNow(Date.now()), SECOND_MS);
    return () => clearInterval(timer);
  }, [moving]);
  return now;
}

function Ticking({ since }: { since: string }) {
  const now = useNow(true);
  return now === undefined
    ? null
    : formatMillis(Math.max(now - new Date(since).getTime(), 0));
}

/** How long a node took, or how long it goes on already. Nothing when that is not known. */
export function Took({ node }: { node: GraphNode }) {
  const took = tookMillis(node);
  if (took !== undefined) {
    return formatMillis(took);
  }
  return node.started_at && !node.ended && node.reached ? (
    <Ticking since={node.started_at} />
  ) : null;
}
