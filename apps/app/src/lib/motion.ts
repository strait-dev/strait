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

const EASE_OUT = [0.23, 1, 0.32, 1] as const;

/** For opacity and color, which never take a spring. */
export const FADE = {
  in: { duration: 0.25, ease: EASE_OUT },
  out: { duration: 0.15, ease: EASE_OUT },
} as const satisfies Record<string, Transition>;
