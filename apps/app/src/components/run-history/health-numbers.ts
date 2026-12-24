import { formatMillis } from "@/lib/format";
import { type HistoryRun, runNumbers } from "./history";

export type HealthNumbers = {
  /** The one number that leads the page. Null while nothing has ended. */
  successRate: number | null;
  /** What the rate is made of. */
  detail: string;
  others: { label: string; note?: string; value: string }[];
};

const orDash = (millis: number | null) =>
  millis === null ? "-" : formatMillis(millis);

/** The numbers of the runs that the page has read, for a thing whose totals the API does not count. */
export function numbersOfRuns(
  runs: HistoryRun[],
  hasMore: boolean
): HealthNumbers {
  const numbers = runNumbers(runs);
  return {
    successRate: numbers.successRate,
    detail:
      numbers.successRate === null
        ? "No run has ended yet"
        : `${numbers.succeeded} of ${numbers.succeeded + numbers.failed} succeeded`,
    others: [
      {
        label: "Total runs",
        value: hasMore ? `${runs.length}+` : `${runs.length}`,
        note: hasMore
          ? `The numbers are of the last ${runs.length}`
          : undefined,
      },
      { label: "Median duration", value: orDash(numbers.medianMs) },
      { label: "Longest", value: orDash(numbers.longestMs) },
      { label: "Failed runs", value: `${numbers.failed}` },
    ],
  };
}
