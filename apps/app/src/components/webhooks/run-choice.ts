import type { RunKind } from "@/hooks/api/types";
import { RUN_KINDS } from "@/lib/status";

/** Which runs the run events of a subscription are about. */
export type RunChoice = { kinds: RunKind[]; topLevelOnly: boolean };

export const EVERY_RUN: RunChoice = {
  kinds: RUN_KINDS,
  topLevelOnly: false,
};

/** The fields of the API. No kind means every kind, also one Strait learns later. */
export function runChoiceFields({ kinds, topLevelOnly }: RunChoice) {
  return {
    kinds: kinds.length === RUN_KINDS.length ? [] : kinds,
    top_level_only: topLevelOnly,
  };
}
