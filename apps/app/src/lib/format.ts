/** Format a micro-USD integer (1 USD = 1,000,000) as a dollar string. */
export function formatMicroUsd(microUsd: number): string {
  return `$${(microUsd / 1_000_000).toFixed(2)}`;
}

/** Capitalize the first letter of a string. */
export function capitalize(str: string): string {
  return str.charAt(0).toUpperCase() + str.slice(1);
}

/** Format a duration between two timestamps as a human-readable string. */
export function formatDuration(
  start: string | null,
  end: string | null
): string {
  if (!start) {
    return "-";
  }
  const s = new Date(start).getTime();
  const e = end ? new Date(end).getTime() : Date.now();
  return formatMillis(e - s);
}

/** Format a number of milliseconds, such as `42ms`, `1.5s`, `2m 3s` or `3h 5m`. */
export function formatMillis(ms: number): string {
  if (ms < 1000) {
    return `${Math.round(ms)}ms`;
  }
  if (ms < 60_000) {
    return `${(ms / 1000).toFixed(1)}s`;
  }
  const totalSecs = Math.round(ms / 1000);
  const mins = Math.floor(totalSecs / 60);
  if (mins < 60) {
    return `${mins}m ${totalSecs % 60}s`;
  }
  const hours = Math.floor(mins / 60);
  return hours < 24
    ? `${hours}h ${mins % 60}m`
    : `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

const KIB = 1024;

/** Format a number of bytes, such as `300 KB` or `3.2 MB`. */
export function formatBytes(bytes: number): string {
  if (bytes < KIB) {
    return `${bytes} B`;
  }
  // Rounded first, so that just under 1 MB never reads as 1024 KB.
  const kilobytes = Math.round(bytes / KIB);
  if (kilobytes < KIB) {
    return `${kilobytes} KB`;
  }
  return `${(bytes / KIB / KIB).toFixed(1)} MB`;
}

/** A limit of a resource. The API leaves out a limit that is not set. */
export function formatLimit(value: number | undefined, unit = ""): string {
  return value ? `${value}${unit}` : "No limit";
}
