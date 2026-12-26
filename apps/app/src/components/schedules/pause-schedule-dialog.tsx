import { Button } from "@setluca/ui/components/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@setluca/ui/components/dialog";
import { Field, FieldLabel } from "@setluca/ui/components/field";
import { Textarea } from "@setluca/ui/components/textarea";
import { useState } from "react";
import { CodeScheduleNotice } from "@/components/schedules/code-schedule";
import type { Schedule } from "@/hooks/api/types";
import { usePauseSchedule } from "@/hooks/api/use-schedules";

/** The most characters the API takes. */
const MAX_REASON_LENGTH = 1000;

type PauseScheduleDialogProps = { onClose: () => void; schedule: Schedule };

/** Pauses a schedule, with a reason for whoever finds it paused. */
export function PauseScheduleDialog({
  onClose,
  schedule,
}: PauseScheduleDialogProps) {
  const pauseSchedule = usePauseSchedule();
  const [reason, setReason] = useState("");
  return (
    <Dialog
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open
    >
      <DialogContent>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            pauseSchedule.mutate(
              { id: schedule.id, reason: reason.trim() || undefined },
              { onSuccess: onClose }
            );
          }}
        >
          <DialogHeader>
            <DialogTitle>Pause {schedule.name}?</DialogTitle>
            <DialogDescription>
              It starts no run until it is resumed. The times in between are not
              made up for.
            </DialogDescription>
          </DialogHeader>
          {schedule.declared_in_code ? (
            <CodeScheduleNotice className="mt-4" />
          ) : null}
          <Field className="py-4">
            <FieldLabel htmlFor="pause-schedule-reason">
              Reason (optional)
            </FieldLabel>
            <Textarea
              autoFocus
              id="pause-schedule-reason"
              maxLength={MAX_REASON_LENGTH}
              onChange={(event) => setReason(event.target.value)}
              rows={3}
              value={reason}
            />
          </Field>
          <DialogFooter>
            <DialogClose render={<Button variant="secondary" />}>
              Cancel
            </DialogClose>
            <Button disabled={pauseSchedule.isPending} type="submit">
              {pauseSchedule.isPending ? "Pausing…" : "Pause schedule"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
