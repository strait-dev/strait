/** The width of a bar in pixels. Without it one value draws a bar as wide as its card. */
export const BAR_SIZE = 24;

const MAX_LABEL_LENGTH = 22;

/** The name of a bar, short enough for the axis. The tooltip shows all of it. */
export const shortLabel = (name: string) =>
  name.length > MAX_LABEL_LENGTH
    ? `${name.slice(0, MAX_LABEL_LENGTH - 1)}…`
    : name;
