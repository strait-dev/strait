import { StatusBadge } from "@setluca/ui/components/status-badge";
import type { Worker } from "@/hooks/api/use-workers";

const WORKER_STATUS: Record<string, { label: string; status: string }> = {
  active: { label: "Connected", status: "enabled" },
  draining: { label: "Finishing", status: "paused" },
  offline: { label: "Offline", status: "disabled" },
};

/** Whether a worker takes runs. One that shuts down finishes those it has. */
export function WorkerStatus({ worker }: { worker: Pick<Worker, "status"> }) {
  const shown = WORKER_STATUS[worker.status] ?? {
    label: worker.status,
    status: worker.status,
  };
  return <StatusBadge {...shown} />;
}
