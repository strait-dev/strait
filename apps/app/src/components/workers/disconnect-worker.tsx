import { ConfirmDelete } from "@/components/common/confirm-delete";
import { useDisconnectWorker, type Worker } from "@/hooks/api/use-workers";

/** Asks before a worker is cut off. */
export function DisconnectWorker({
  onClose,
  worker,
}: {
  onClose: () => void;
  worker: Worker | null;
}) {
  const disconnect = useDisconnectWorker();
  return (
    <ConfirmDelete
      action="Disconnect"
      description="Strait closes its connection. A worker that is still running can connect again, so stop its process or revoke its key to keep it away."
      onClose={onClose}
      onConfirm={() => {
        if (worker) {
          disconnect.mutate({ id: worker.id });
        }
      }}
      open={!!worker}
      title={`Disconnect ${worker?.hostname || worker?.id || "worker"}?`}
    />
  );
}
