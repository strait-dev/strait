const DEFAULT_SHORT_RUN_ID_LENGTH = 8;

/**
 * Shortens an id for display. An id starts with its kind and a millisecond
 * timestamp, so ids made close together start the same. The trailing characters are random and tell them apart. Only use the
 * result for display: copy actions and tooltips must keep the full id.
 */
export function shortRunId(
  id: string,
  length: number = DEFAULT_SHORT_RUN_ID_LENGTH
): string {
  return id.length <= length ? id : id.slice(-length);
}
