/** Something that ran from `start` to `end`. No `end` means that it goes on. */
export type OrderedItem = { start?: number; end?: number };

/**
 * The order that the times of the items prove: one came before another when it ended before the other started. A pair
 * that others between them already prove is left out, so a chain of steps is a line and not a web.
 */
export function provenOrder<Item extends OrderedItem>(
  items: readonly Item[]
): { pairs: [Item, Item][]; first: Item[]; last: Item[] } {
  const sorted = [...items].sort(
    (a, b) =>
      (a.start ?? Number.POSITIVE_INFINITY) -
        (b.start ?? Number.POSITIVE_INFINITY) ||
      (a.end ?? Number.POSITIVE_INFINITY) -
        (b.end ?? Number.POSITIVE_INFINITY) ||
      0
  );
  const pairs: [Item, Item][] = [];
  const hasBefore = new Set<Item>();
  const hasAfter = new Set<Item>();
  for (const [index, item] of sorted.entries()) {
    const { start } = item;
    if (start === undefined) {
      continue;
    }
    // Only earlier in the list, so that two items of no length at one time never precede each other.
    const before = sorted
      .slice(0, index)
      .filter(({ end }) => end !== undefined && end <= start);
    const nearest = before.at(-1);
    for (const one of before) {
      const proven =
        one !== nearest && (one.end as number) <= (nearest?.start as number);
      if (!proven) {
        pairs.push([one, item]);
        hasBefore.add(item);
        hasAfter.add(one);
      }
    }
  }
  return {
    pairs,
    first: sorted.filter((item) => !hasBefore.has(item)),
    last: sorted.filter((item) => !hasAfter.has(item)),
  };
}
