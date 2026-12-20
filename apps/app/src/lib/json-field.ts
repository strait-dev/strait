/** Reads an optional JSON field of a form. An empty one has no value. */
export function parseJsonField(
  text: string
): { value: unknown } | { error: string } {
  if (!text.trim()) {
    return { value: undefined };
  }
  try {
    return { value: JSON.parse(text) };
  } catch {
    return { error: "This is not valid JSON." };
  }
}
