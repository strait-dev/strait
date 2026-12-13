const DEFAULT_SHORT_RUN_ID_LENGTH = 8;

/**
 * Shortens a run id for display. Run ids are UUIDv7, whose leading characters
 * are a millisecond timestamp, so runs created close together share their
 * prefix. The trailing characters are random and tell runs apart. Only use the
 * result for display: copy actions and tooltips must keep the full id.
 */
export function shortRunId(
  id: string,
  length: number = DEFAULT_SHORT_RUN_ID_LENGTH
): string {
  return id.length <= length ? id : id.slice(-length);
}
