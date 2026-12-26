import type { RunStatus, StepRunStatus } from "@/hooks/api/types";

type Tone = "success" | "failure" | "active" | "waiting" | "idle" | "stopped";

const TONES = {
  completed: "success",
  failed: "failure",
  timed_out: "failure",
  dead_letter: "failure",
  running: "active",
  waiting: "waiting",
  paused: "waiting",
  retrying: "waiting",
  scheduled: "idle",
  queued: "idle",
  pending: "idle",
  skipped: "stopped",
  canceled: "stopped",
  expired: "stopped",
} as const satisfies Record<RunStatus | StepRunStatus | "retrying", Tone>;

/** The color of each tone. It never stands alone: a label or an icon says the same. */
export const TONE_COLORS = {
  success: "var(--success)",
  failure: "var(--destructive)",
  active: "var(--brand)",
  waiting: "var(--status-waiting)",
  idle: "var(--chart-neutral)",
  stopped: "var(--muted-foreground)",
} as const satisfies Record<Tone, string>;

/** What a status means for the reader. The graph, the charts and the lists all color a status through this. */
export const statusTone = (status: string): Tone =>
  status in TONES ? TONES[status as keyof typeof TONES] : "idle";

export const statusColor = (status: string): string =>
  TONE_COLORS[statusTone(status)];
