import { StatusBadge } from "@setluca/ui/components/status-badge";
import { RelativeTime } from "@/components/common/relative-time";
import type { Schedule } from "@/hooks/api/types";

const REFUSAL_LABELS: Record<string, string> = {
  job_disabled: "The job is disabled",
  job_paused: "The job is paused",
  pipeline_disabled: "The pipeline is disabled",
  workflow_disabled: "The workflow is disabled",
  workflow_archived: "The workflow is archived",
  payload_invalid: "The payload does not match the schema of the target",
};

/** Why a scheduled time started no run. */
export function refusalLabel(reason: string | undefined): string {
  if (!reason) {
    return "No reason given";
  }
  return REFUSAL_LABELS[reason] ?? reason.replaceAll("_", " ");
}

export function ScheduleStatus({ schedule }: { schedule: Schedule }) {
  if (schedule.paused_at) {
    return <StatusBadge showDot status="paused" />;
  }
  return schedule.next_fire_at ? (
    <StatusBadge label="Active" showDot status="enabled" />
  ) : (
    <StatusBadge label="No next time" showDot status="inactive" />
  );
}

export function NextFire({ schedule }: { schedule: Schedule }) {
  return schedule.next_fire_at ? (
    <RelativeTime value={schedule.next_fire_at} />
  ) : (
    "-"
  );
}

export function LastRefusal({ schedule }: { schedule: Schedule }) {
  if (!schedule.last_refused_at) {
    return "-";
  }
  return (
    <span>
      {refusalLabel(schedule.last_refused_reason)},{" "}
      <RelativeTime value={schedule.last_refused_at} />
    </span>
  );
}
