import type { Transition } from "motion/react";

/**
 * The one set of springs and timings for Motion. CSS transitions use the tokens of @setluca/ui instead
 * (`--duration-fast`, `--duration-base`, `--ease-out`). Springs never bounce.
 */
export const SPRING = {
  /** Small swaps: an icon, a badge, a number. */
  small: { type: "spring", duration: 0.3, bounce: 0 },
  /** Something that travels, as a tab indicator or a node of a graph. */
  move: { type: "spring", duration: 0.4, bounce: 0 },
  /** A panel or a drawer. */
  panel: { type: "spring", duration: 0.45, bounce: 0 },
} as const satisfies Record<string, Transition>;
