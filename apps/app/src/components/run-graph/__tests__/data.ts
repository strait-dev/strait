import type { Run, RunStep } from "@/hooks/api/types";

export const at = (seconds: number) =>
  new Date(Date.UTC(2026, 0, 1, 0, 0, seconds)).toISOString();

export const run = (fields: Partial<Run> = {}): Run => ({
  id: "r1",
  project_id: "p1",
  kind: "job",
  status: "completed",
  target: { kind: "job", id: "j1" },
  triggered_by: "api",
  created_at: at(0),
  started_at: at(0),
  finished_at: at(10),
  parent_run_id: null,
  replay_of_run_id: null,
  schedule_id: null,
  ...fields,
});

export const workflow = (
  fields: Partial<NonNullable<RunStep["workflow"]>> = {}
): RunStep["workflow"] => ({
  kind: "run",
  counter: 0,
  child_run_id: null,
  timed_out: false,
  ...fields,
});

export const step = (
  step_ref: string,
  fields: Partial<RunStep> = {}
): RunStep => ({
  id: step_ref,
  run_id: "r1",
  step_ref,
  status: "completed",
  attempt: 1,
  started_at: at(0),
  finished_at: at(2),
  workflow: workflow(),
  ...fields,
});
