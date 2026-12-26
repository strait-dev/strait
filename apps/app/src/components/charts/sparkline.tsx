const WIDTH = 100;
const HEIGHT = 24;
const PAD = 2;

/** The path of a line through the known values. It breaks at a value that is not known. */
export function sparklinePath(values: (number | null)[]): string {
  const known = values.filter((value) => value !== null);
  if (known.length < 2) {
    return "";
  }
  const lowest = Math.min(...known);
  const spread = Math.max(...known) - lowest;
  const step = WIDTH / (values.length - 1);
  let path = "";
  let drawing = false;
  for (const [index, value] of values.entries()) {
    if (value === null) {
      drawing = false;
      continue;
    }
    // A flat line sits in the middle: it is neither the best nor the worst.
    const share = spread === 0 ? 0.5 : (value - lowest) / spread;
    const y = HEIGHT - PAD - share * (HEIGHT - 2 * PAD);
    path += `${drawing ? "L" : "M"}${(index * step).toFixed(1)},${y.toFixed(1)}`;
    drawing = true;
  }
  return path;
}

/** The shape of a trend beside its number, which says the same in words. */
export function Sparkline({ values }: { values: (number | null)[] }) {
  return (
    <svg
      aria-hidden="true"
      className="h-6 w-full text-muted-foreground"
      preserveAspectRatio="none"
      viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
    >
      <path
        d={sparklinePath(values)}
        fill="none"
        stroke="currentColor"
        strokeLinecap="round"
        strokeLinejoin="round"
        strokeWidth={1.5}
        vectorEffect="non-scaling-stroke"
      />
    </svg>
  );
}
