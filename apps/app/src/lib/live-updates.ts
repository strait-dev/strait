import type { QueryClient, QueryKey } from "@tanstack/react-query";
import { queryKeys } from "@/hooks/query-keys";

/** The route of the dashboard that passes the stream of the API through. */
export const LIVE_UPDATES_PATH = "/api/live";

const FIRST_RETRY_MS = 1000;
const LONGEST_RETRY_MS = 60_000;
/** A stream that ends sooner than this counts as one more failure. */
const HEALTHY_AFTER_MS = 30_000;
/** How often the pages read again while there is no stream. */
const FALLBACK_POLL_MS = 60_000;
/** A repeat follows its first copy closely, so a short memory is enough. */
const REMEMBERED_EVENTS = 1000;

/**
 * The data that the changes of a project move, and how often it is read again.
 * The first `burst` changes are read at once, at least `gapMs` apart. After
 * that one read is allowed for each `everyMs`, so that a project whose runs
 * change all the time does not use up the request limit of the person.
 */
const LIVE_DATA: {
  /** Also read for an update about an approval, whose run may not have moved. */
  approvals?: boolean;
  keys: QueryKey[];
  burst: number;
  gapMs: number;
  everyMs: number;
}[] = [
  {
    keys: [queryKeys.runs._def],
    burst: 10,
    gapMs: 500,
    everyMs: 4000,
  },
  {
    approvals: true,
    keys: [queryKeys.approvals._def],
    burst: 10,
    gapMs: 500,
    everyMs: 4000,
  },
  {
    keys: [
      queryKeys.dlq._def,
      queryKeys.waits._def,
      queryKeys.schedules._def,
      ["stats"],
    ],
    burst: 1,
    gapMs: 5000,
    everyMs: 5000,
  },
  {
    keys: [queryKeys.usage._def, ["analytics"]],
    burst: 1,
    gapMs: 60_000,
    everyMs: 60_000,
  },
];

type Reader = { request: () => void; stop: () => void };

/**
 * Reads again when asked to, never twice at the same time. A change that comes
 * during a read starts one more read after it, so the last change always shows.
 */
function createReader(
  read: () => Promise<unknown>,
  { burst, gapMs, everyMs }: { burst: number; gapMs: number; everyMs: number }
): Reader {
  let allowed = burst;
  let countedAt = Date.now();
  let earliest = 0;
  let wanted = false;
  let reading = false;
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const waitMs = (now: number): number => {
    const earned = Math.floor((now - countedAt) / everyMs);
    if (earned > 0) {
      allowed = Math.min(burst, allowed + earned);
      countedAt += earned * everyMs;
    }
    const untilAllowed = allowed > 0 ? 0 : countedAt + everyMs - now;
    return Math.max(earliest - now, untilAllowed, 0);
  };

  const run = async () => {
    if (stopped || reading || timer !== undefined || !wanted) {
      return;
    }
    const now = Date.now();
    const wait = waitMs(now);
    if (wait > 0) {
      timer = setTimeout(() => {
        timer = undefined;
        run();
      }, wait);
      return;
    }
    if (allowed === burst) {
      countedAt = now;
    }
    allowed -= 1;
    earliest = now + gapMs;
    wanted = false;
    reading = true;
    // A query keeps its own error, and the page shows it.
    await read().catch(() => undefined);
    reading = false;
    run();
  };

  return {
    request: () => {
      wanted = true;
      run();
    },
    stop: () => {
      stopped = true;
      clearTimeout(timer);
    },
  };
}

/** What `table` says in an update about an approval. */
const APPROVALS_TABLE = "approvals";

/** The parts of an update that the dashboard uses. Its record stays unread. */
type LiveUpdate = {
  /** The public id of the update, which is the same on each copy of it. */
  event_id?: string;
  /** What changed. */
  table?: string;
};

const textIn = (update: object, name: keyof LiveUpdate): string | undefined => {
  const value: unknown = Reflect.get(update, name);
  return typeof value === "string" ? value : undefined;
};

/** An update that cannot be read says that anything may have changed. */
function parseUpdate(data: unknown): LiveUpdate {
  try {
    const update: unknown = JSON.parse(String(data));
    return typeof update === "object" && update !== null
      ? { event_id: textIn(update, "event_id"), table: textIn(update, "table") }
      : {};
  } catch {
    return {};
  }
}

/**
 * Keeps the pages of one browser tab up to date with the active project. An
 * update only says that something changed: the page reads the data again through
 * its own queries. The stream has no replay, so each time it opens everything
 * that can change is read again. A hidden tab holds no stream.
 *
 * Returns the function that ends it.
 */
export function startLiveUpdates(queryClient: QueryClient): () => void {
  let source: EventSource | undefined;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let pollTimer: ReturnType<typeof setInterval> | undefined;
  let failures = 0;
  const seen = new Set<string>();

  const readers = LIVE_DATA.map(({ keys, approvals = false, ...pace }) => ({
    approvals,
    ...createReader(
      () =>
        Promise.all(
          keys.map((queryKey) => queryClient.invalidateQueries({ queryKey }))
        ),
      pace
    ),
  }));
  const readAgain = (update?: LiveUpdate) => {
    const onlyApprovals = update?.table === APPROVALS_TABLE;
    for (const reader of readers) {
      if (!onlyApprovals || reader.approvals) {
        reader.request();
      }
    }
  };

  const isRepeat = ({ event_id: id }: LiveUpdate): boolean => {
    if (id === undefined) {
      return false;
    }
    if (seen.has(id)) {
      return true;
    }
    seen.add(id);
    if (seen.size > REMEMBERED_EVENTS) {
      const [oldest] = seen;
      seen.delete(oldest as string);
    }
    return false;
  };

  const startPolling = () => {
    pollTimer ??= setInterval(() => readAgain(), FALLBACK_POLL_MS);
  };
  const stopPolling = () => {
    clearInterval(pollTimer);
    pollTimer = undefined;
  };

  const disconnect = () => {
    source?.close();
    source = undefined;
    clearTimeout(retryTimer);
  };

  const connect = () => {
    disconnect();
    const opened = new EventSource(LIVE_UPDATES_PATH);
    source = opened;
    let openedAt: number | undefined;
    opened.onopen = () => {
      openedAt = Date.now();
      stopPolling();
      readAgain();
    };
    opened.addEventListener("activity", (event) => {
      const update = parseUpdate((event as MessageEvent).data);
      if (!isRepeat(update)) {
        readAgain(update);
      }
    });
    // The browser would try again by itself on a fixed delay, and never after a
    // refusal. Every tab of a restarted server would come back at once.
    opened.onerror = () => {
      disconnect();
      startPolling();
      if (openedAt !== undefined && Date.now() - openedAt >= HEALTHY_AFTER_MS) {
        failures = 0;
      }
      const longest = Math.min(
        LONGEST_RETRY_MS,
        FIRST_RETRY_MS * 2 ** failures
      );
      failures += 1;
      retryTimer = setTimeout(connect, longest * (0.5 + Math.random() / 2));
    };
  };

  const onVisibilityChange = () => {
    if (document.visibilityState === "hidden") {
      disconnect();
      stopPolling();
      return;
    }
    if (source === undefined) {
      failures = 0;
      startPolling();
      connect();
    }
  };

  document.addEventListener("visibilitychange", onVisibilityChange);
  onVisibilityChange();

  return () => {
    document.removeEventListener("visibilitychange", onVisibilityChange);
    disconnect();
    stopPolling();
    for (const reader of readers) {
      reader.stop();
    }
  };
}
