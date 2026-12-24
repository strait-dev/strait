import { formatMillis } from "@/lib/format";

/** The width of a bar in pixels. Without it one value draws a bar as wide as its card. */
export const BAR_SIZE = 24;

const MAX_LABEL_LENGTH = 22;

/** The name of a bar, short enough for the axis. The tooltip shows all of it. */
export const shortLabel = (name: string) =>
  name.length > MAX_LABEL_LENGTH
    ? `${name.slice(0, MAX_LABEL_LENGTH - 1)}…`
    : name;

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

/** The stretches of time that analytics cover, by how each is read and named. */
export const PERIODS = {
  "24h": { bucket: "hour", count: 24, label: "24 hours" },
  "7d": { bucket: "day", count: 7, label: "7 days" },
  "30d": { bucket: "day", count: 30, label: "30 days" },
  "90d": { bucket: "day", count: 90, label: "90 days" },
} as const;

export type Period = keyof typeof PERIODS;
export type Bucket = (typeof PERIODS)[Period]["bucket"];

export const PERIOD_KEYS = Object.keys(PERIODS) as Period[];

const bucketMs = (bucket: Bucket) => (bucket === "hour" ? HOUR_MS : DAY_MS);

type TimeRange = { from: string; to: string };

/**
 * The time a period covers, and the same stretch just before it. Both start on a whole hour or UTC day, as the API
 * counts them, and end after the same share of their last one. So a day that has just begun is never held against a
 * whole one.
 */
export function periodRanges(
  period: Period,
  now: number
): { current: TimeRange; previous: TimeRange } {
  const { bucket, count } = PERIODS[period];
  const size = bucketMs(bucket);
  const from = Math.floor(now / size) * size - (count - 1) * size;
  const range = (shift: number): TimeRange => ({
    from: new Date(from - shift).toISOString(),
    to: new Date(now - shift).toISOString(),
  });
  return { current: range(0), previous: range(count * size) };
}

/**
 * One row for each hour or day of the range. The API leaves out one in which nothing happened, and a chart without it
 * would draw its neighbors side by side.
 */
export function fillBuckets<Row extends { period: string }>(
  rows: Row[],
  { from, to }: TimeRange,
  bucket: Bucket,
  empty: Omit<Row, "period">
): Row[] {
  const size = bucketMs(bucket);
  const byStart = new Map(
    rows.map((row) => [new Date(row.period).getTime(), row])
  );
  const filled: Row[] = [];
  const end = new Date(to).getTime();
  for (
    let start = Math.floor(new Date(from).getTime() / size) * size;
    start < end;
    start += size
  ) {
    const period = new Date(start).toISOString();
    filled.push({ ...empty, ...byStart.get(start), period } as Row);
  }
  return filled;
}

/** The runs that ended, out of those created in one hour or day. */
export type RunBucket = {
  period: string;
  completed: number;
  /** Failed, became a dead letter or timed out. */
  failed: number;
  /** The part of `failed` that timed out. */
  timed_out: number;
  /** Canceled or expired. */
  stopped: number;
  total: number;
};

/** Puts the counts of the API into the three groups of the charts, which add up to the total. */
export function runBucket(row: {
  period: string;
  completed: number;
  failed: number;
  timed_out: number;
  total: number;
}): RunBucket {
  const failed = row.failed + row.timed_out;
  return {
    period: row.period,
    completed: row.completed,
    failed,
    timed_out: row.timed_out,
    stopped: Math.max(row.total - row.completed - failed, 0),
    total: row.total,
  };
}

export type RunTotals = Omit<RunBucket, "period">;

export function runTotals(buckets: RunTotals[]): RunTotals {
  const totals: RunTotals = {
    completed: 0,
    failed: 0,
    timed_out: 0,
    stopped: 0,
    total: 0,
  };
  for (const bucket of buckets) {
    for (const key of Object.keys(totals) as (keyof RunTotals)[]) {
      totals[key] += bucket[key];
    }
  }
  return totals;
}

/** The share of runs that completed, in percent. Null without a run, because no runs is not a rate of 0. */
export const successRate = ({
  completed,
  total,
}: Pick<RunTotals, "completed" | "total">): number | null =>
  total > 0 ? (completed / total) * 100 : null;

/** A rate in percent. Only a perfect one reads as 100%. */
export function formatRate(rate: number): string {
  if (rate === 100) {
    return "100%";
  }
  return `${(Math.min(Math.floor(rate * 10), 999) / 10).toFixed(1)}%`;
}

export type Change = {
  direction: "up" | "down" | "neutral";
  text: string;
};

type ChangeUnit = "percent" | "points" | "count";

const CHANGE_TEXT: Record<ChangeUnit, (size: number) => string> = {
  percent: (size) => `${Math.round(size).toLocaleString("en-US")}%`,
  points: (size) => `${size.toFixed(1)} pts`,
  count: (size) => size.toLocaleString("en-US"),
};

const NOTHING = /^0(\.0)?\D*$/;

/** How a number moved against the period before. Null when one of the two is not known, or nothing to compare with. */
export function changeSince(
  current: number | null,
  previous: number | null,
  unit: ChangeUnit
): Change | null {
  if (
    current === null ||
    previous === null ||
    (unit === "percent" && previous === 0)
  ) {
    return null;
  }
  const difference = current - previous;
  const size = Math.abs(
    unit === "percent" ? (difference / previous) * 100 : difference
  );
  const text = CHANGE_TEXT[unit](size);
  if (NOTHING.test(text)) {
    return { direction: "neutral", text: "No change" };
  }
  return difference > 0
    ? { direction: "up", text: `+${text}` }
    : { direction: "down", text: `-${text}` };
}

/** The lowest value of an axis of rates: a step of ten under the lowest one, so that a small drop can be seen. */
export function rateAxisStart(rates: (number | null)[]): number {
  const known = rates.filter((rate) => rate !== null);
  const lowest = known.length > 0 ? Math.min(...known) : 0;
  return Math.max(Math.floor((lowest - 1) / 10) * 10, 0);
}

const dateFormat = (options: Intl.DateTimeFormatOptions) =>
  new Intl.DateTimeFormat("en-US", options);
const HOUR_TICK = dateFormat({
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});
const HOUR_LABEL = dateFormat({
  weekday: "short",
  day: "numeric",
  month: "short",
});
const DAY_TICK = dateFormat({
  day: "numeric",
  month: "short",
  timeZone: "UTC",
});
const DAY_LABEL = dateFormat({
  weekday: "short",
  day: "numeric",
  month: "short",
  timeZone: "UTC",
});

/** The start of an hour in the time zone of the person, or a day in UTC, for an axis. */
export const formatBucketTick = (period: string, bucket: Bucket) =>
  (bucket === "hour" ? HOUR_TICK : DAY_TICK).format(new Date(period));

/** The same in full, for a tooltip. */
export function formatBucket(period: string, bucket: Bucket): string {
  const start = new Date(period);
  if (bucket === "day") {
    return DAY_LABEL.format(start);
  }
  const end = new Date(start.getTime() + HOUR_MS);
  return `${HOUR_LABEL.format(start)}, ${HOUR_TICK.format(start)} to ${HOUR_TICK.format(end)}`;
}

/** A duration that is not known has no value to show. */
export const formatKnownMillis = (ms: number | null) =>
  ms === null ? "n/a" : formatMillis(ms);

/** The groups that the API sorts durations into, from fast to slow. */
const DURATION_LABELS = new Map([
  ["<1s", "< 1s"],
  ["1-5s", "1-5s"],
  ["5-30s", "5-30s"],
  ["30-60s", "30-60s"],
  [">60s", "> 60s"],
]);

/** One column for each group, also for one that has no runs and is left out by the API. */
export function durationColumns(
  rows: { count: number; range: string }[]
): { count: number; label: string }[] {
  const counts = new Map(rows.map(({ count, range }) => [range, count]));
  return [...DURATION_LABELS].map(([range, label]) => ({
    label,
    count: counts.get(range) ?? 0,
  }));
}
