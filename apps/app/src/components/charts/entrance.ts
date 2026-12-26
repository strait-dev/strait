/**
 * How a chart comes in: once, when it is first drawn, and never again when its numbers change. `starting:` runs on the
 * first style of an element only. Without motion it fades.
 */
export const CHART_ENTRANCE =
  "origin-bottom transition-[opacity,translate] duration-(--duration-entrance) ease-out starting:opacity-0 motion-safe:starting:translate-y-2";

/** For numbers of the period before, which stay, dimmed, until the new ones are in. */
export const dimmedWhile = (refreshing: boolean) =>
  `transition-opacity duration-(--duration-fast)${refreshing ? " opacity-50" : ""}`;
