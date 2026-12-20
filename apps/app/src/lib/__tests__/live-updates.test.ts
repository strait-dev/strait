import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { queryKeys } from "@/hooks/query-keys";
import { LIVE_UPDATES_PATH, startLiveUpdates } from "@/lib/live-updates";

const MINUTE = 60_000;

/** The stream of the browser, which the test opens, feeds and breaks. */
class FakeEventSource extends EventTarget {
  static all: FakeEventSource[] = [];
  onopen: (() => void) | null = null;
  onerror: (() => void) | null = null;
  closed = false;
  readonly url: string;

  constructor(url: string) {
    super();
    this.url = url;
    FakeEventSource.all.push(this);
  }
  close() {
    this.closed = true;
  }
  send(update: unknown) {
    this.dispatchEvent(
      new MessageEvent("activity", {
        data: typeof update === "string" ? update : JSON.stringify(update),
      })
    );
  }
}

const streams = FakeEventSource.all;
const stream = () => {
  const latest = streams.at(-1);
  if (!latest) {
    throw new Error("no stream was opened");
  }
  return latest;
};
const openStreams = () => streams.filter(({ closed }) => !closed).length;

const runChanged = (id: string) => ({
  event_id: id,
  version: 1,
  topic: "run.status_changed",
  table: "job_runs",
  aggregate_id: "run_1",
  action: "update",
  record: { run_id: "run_1", from_status: "running", status: "completed" },
});

const approvalChanged = (id: string) => ({
  event_id: id,
  version: 1,
  topic: "approval.status_changed",
  table: "approvals",
  aggregate_id: "appr_1",
  action: "update",
  record: { approval_id: "appr_1", run_id: "run_1", status: "approved" },
});

let visibility: DocumentVisibilityState;
const show = (state: DocumentVisibilityState) => {
  visibility = state;
  document.dispatchEvent(new Event("visibilitychange"));
};

let queryClient: QueryClient;
let ends: (() => void)[];
let status: string;
const readRuns = vi.fn(async () => status);

/** A page that shows the list of runs. */
const watch = (
  queryKey: readonly unknown[],
  queryFn: () => Promise<string>
) => {
  const observer = new QueryObserver(queryClient, {
    queryKey,
    queryFn,
    staleTime: Number.POSITIVE_INFINITY,
  });
  ends.push(observer.subscribe(() => undefined));
  return observer;
};

const start = async () => {
  const runs = watch(queryKeys.runs.list({}).queryKey, readRuns);
  await vi.advanceTimersByTimeAsync(0);
  const end = startLiveUpdates(queryClient);
  ends.push(end);
  return { runs, end };
};

const startOpen = async () => {
  const started = await start();
  stream().onopen?.();
  // Long enough for every kind of data to be read at once again.
  await vi.advanceTimersByTimeAsync(2 * MINUTE);
  readRuns.mockClear();
  return started;
};

beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal("EventSource", FakeEventSource);
  vi.spyOn(document, "visibilityState", "get").mockImplementation(
    () => visibility
  );
  visibility = "visible";
  status = "queued";
  streams.length = 0;
  ends = [];
  readRuns.mockClear();
  queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
});

afterEach(() => {
  for (const end of ends) {
    end();
  }
  queryClient.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("E2E-035 a page shows the new status of a run in under a second", () => {
  it("opens one stream, on the dashboard and with nothing in its address", async () => {
    await startOpen();

    expect(streams.map(({ url }) => url)).toEqual([LIVE_UPDATES_PATH]);
  });

  it("reads the run again as soon as it changes", async () => {
    const { runs } = await startOpen();
    status = "completed";

    stream().send(runChanged("evt_1"));
    await vi.advanceTimersByTimeAsync(0);

    expect(runs.getCurrentResult().data).toBe("completed");
  });

  it("shows the last of several quick changes within a second", async () => {
    const { runs } = await startOpen();

    for (const next of ["dequeued", "running", "completed"]) {
      status = next;
      stream().send(runChanged(`evt_${next}`));
      await vi.advanceTimersByTimeAsync(50);
    }
    await vi.advanceTimersByTimeAsync(800);

    expect(runs.getCurrentResult().data).toBe("completed");
    expect(readRuns).toHaveBeenCalledTimes(2);
  });

  it("reads once more when a change comes during a read", async () => {
    const { runs } = await startOpen();
    readRuns.mockImplementationOnce(async () => {
      const read = status;
      await new Promise((resolve) => setTimeout(resolve, 300));
      return read;
    });
    stream().send(runChanged("evt_1"));
    await vi.advanceTimersByTimeAsync(100);
    status = "completed";
    stream().send(runChanged("evt_2"));
    await vi.advanceTimersByTimeAsync(800);

    expect(runs.getCurrentResult().data).toBe("completed");
  });

  it("slows down for a project that changes all the time", async () => {
    await startOpen();

    for (let n = 0; n < 600; n += 1) {
      stream().send(runChanged(`evt_${n}`));
      await vi.advanceTimersByTimeAsync(100);
    }

    // The first 10, then one each 4 seconds.
    expect(readRuns.mock.calls.length).toBeGreaterThan(20);
    expect(readRuns.mock.calls.length).toBeLessThanOrEqual(26);
  });

  it("ignores a repeat of an update", async () => {
    await startOpen();

    stream().send(runChanged("evt_1"));
    await vi.advanceTimersByTimeAsync(5000);
    stream().send(runChanged("evt_1"));
    await vi.advanceTimersByTimeAsync(5000);

    expect(readRuns).toHaveBeenCalledTimes(1);
  });

  it("reads again on an update that it cannot read", async () => {
    await startOpen();

    stream().send("not json");
    await vi.advanceTimersByTimeAsync(0);

    expect(readRuns).toHaveBeenCalledTimes(1);
  });

  it("reads the approvals again when one changes, and not the runs", async () => {
    const readApprovals = vi.fn(async () => "pending");
    watch(queryKeys.approvals.list({}).queryKey, readApprovals);
    await startOpen();
    readApprovals.mockClear();

    stream().send(approvalChanged("evt_1"));
    await vi.advanceTimersByTimeAsync(5000);

    expect(readApprovals).toHaveBeenCalledTimes(1);
    expect(readRuns).not.toHaveBeenCalled();
  });

  it("reads the approvals again when a run changes", async () => {
    const readApprovals = vi.fn(async () => "pending");
    watch(queryKeys.approvals.list({}).queryKey, readApprovals);
    await startOpen();
    readApprovals.mockClear();

    stream().send(runChanged("evt_1"));
    await vi.advanceTimersByTimeAsync(0);

    expect(readApprovals).toHaveBeenCalledTimes(1);
  });

  it("reads costs at most once a minute", async () => {
    const readCosts = vi.fn(async () => "1");
    watch(queryKeys.usage.projectCosts.queryKey, readCosts);
    await startOpen();
    readCosts.mockClear();

    for (let n = 0; n < 50; n += 1) {
      stream().send(runChanged(`evt_${n}`));
      await vi.advanceTimersByTimeAsync(1000);
    }

    expect(readCosts).toHaveBeenCalledTimes(1);
  });
});

describe("EVT-210 a page that missed updates reads again", () => {
  it("shows what changed while the stream was down", async () => {
    const { runs } = await startOpen();
    stream().onerror?.();
    status = "completed";

    await vi.advanceTimersByTimeAsync(1000);
    expect(streams).toHaveLength(2);
    stream().onopen?.();
    await vi.advanceTimersByTimeAsync(0);

    expect(runs.getCurrentResult().data).toBe("completed");
  });

  it("shows what changed between the load of the page and the first stream", async () => {
    const { runs } = await start();
    status = "running";

    stream().onopen?.();
    await vi.advanceTimersByTimeAsync(0);

    expect(runs.getCurrentResult().data).toBe("running");
  });

  it("asks once a minute while the stream is down, and stops when it is back", async () => {
    await startOpen();
    const down = setInterval(() => {
      if (!stream().closed) {
        stream().onerror?.();
      }
    }, 10);
    stream().onerror?.();

    await vi.advanceTimersByTimeAsync(3 * MINUTE);
    expect(readRuns).toHaveBeenCalledTimes(3);

    clearInterval(down);
    await vi.advanceTimersByTimeAsync(MINUTE);
    stream().onopen?.();
    await vi.advanceTimersByTimeAsync(1000);
    readRuns.mockClear();
    await vi.advanceTimersByTimeAsync(10 * MINUTE);
    expect(readRuns).not.toHaveBeenCalled();
  });

  it("waits longer after each failure, also when the stream opens and ends", async () => {
    vi.spyOn(Math, "random").mockReturnValue(1);
    await start();
    const waits: number[] = [];
    for (let n = 0; n < 8; n += 1) {
      const before = streams.length;
      stream().onopen?.();
      stream().onerror?.();
      let waited = 0;
      while (streams.length === before) {
        await vi.advanceTimersByTimeAsync(1000);
        waited += 1;
      }
      waits.push(waited);
    }

    expect(waits).toEqual([1, 2, 4, 8, 16, 32, 60, 60]);
  });

  it("holds no stream in a hidden tab and reads again when it shows", async () => {
    const { runs } = await startOpen();

    show("hidden");
    status = "failed";
    await vi.advanceTimersByTimeAsync(10 * MINUTE);
    expect(openStreams()).toBe(0);
    expect(readRuns).not.toHaveBeenCalled();

    show("visible");
    expect(openStreams()).toBe(1);
    stream().onopen?.();
    await vi.advanceTimersByTimeAsync(0);
    expect(runs.getCurrentResult().data).toBe("failed");
  });

  it("ends with the page", async () => {
    const { end } = await startOpen();
    stream().onerror?.();

    end();
    show("visible");
    await vi.advanceTimersByTimeAsync(10 * MINUTE);

    expect(openStreams()).toBe(0);
    expect(streams).toHaveLength(1);
    expect(readRuns).not.toHaveBeenCalled();
  });
});
