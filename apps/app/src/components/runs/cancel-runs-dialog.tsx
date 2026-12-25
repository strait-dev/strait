import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@setluca/ui/components/alert-dialog";
import { useCancelRun } from "@/hooks/api/use-runs";

type CancelRunsDialogProps = {
  /** The runs to ask about. It is closed while there are none. */
  ids: string[];
  onClose: () => void;
};

/** Asks before it cancels runs, which nothing can undo. */
export function CancelRunsDialog({ ids, onClose }: CancelRunsDialogProps) {
  const cancelRun = useCancelRun();
  const one = ids.length === 1;
  return (
    <AlertDialog
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open={ids.length > 0}
    >
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {one ? "Cancel this run?" : `Cancel ${ids.length} runs?`}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {one
              ? "It stops where it is and does not go on. You can replay it later."
              : "They stop where they are and do not go on. You can replay them later."}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Keep running</AlertDialogCancel>
          <AlertDialogAction
            onClick={() => {
              for (const id of ids) {
                cancelRun.mutate({ run_id: id });
              }
              onClose();
            }}
            variant="destructive"
          >
            {one ? "Cancel run" : `Cancel ${ids.length} runs`}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
