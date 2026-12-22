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
  const ms = e - s;
  if (ms < 1000) {
    return `${ms}ms`;
  }
  if (ms < 60_000) {
    return `${(ms / 1000).toFixed(1)}s`;
  }
  const mins = Math.floor(ms / 60_000);
  const secs = Math.round((ms % 60_000) / 1000);
  return `${mins}m ${secs}s`;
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
