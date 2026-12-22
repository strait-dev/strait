import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@setluca/ui/components/dialog";
import { Field, FieldError, FieldLabel } from "@setluca/ui/components/field";
import { Textarea } from "@setluca/ui/components/textarea";
import { useNavigate } from "@tanstack/react-router";
import { useId, useState } from "react";
import { useTriggerWorkflow, type Workflow } from "@/hooks/api/use-workflows";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlayActionIcon } from "@/lib/icons";

function isJson(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/** Starts a run of a workflow with the input that the person writes, and opens it. */
export function TriggerWorkflow({
  workflow,
}: {
  workflow: Pick<Workflow, "id" | "slug">;
}) {
  const id = useId();
  const isHydrated = useIsHydrated();
  const navigate = useNavigate();
  const trigger = useTriggerWorkflow();
  const [open, setOpen] = useState(false);
  const [input, setInput] = useState("{}");
  const invalid = !isJson(input);

  return (
    <Dialog onOpenChange={setOpen} open={open}>
      <DialogTrigger
        render={<Button disabled={!isHydrated} variant="brand-solid" />}
      >
        <HugeiconsIcon className="mr-1.5" icon={PlayActionIcon} size={14} />
        Trigger
      </DialogTrigger>
      <DialogContent>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            trigger.mutate(
              { id: workflow.id, input },
              {
                onSuccess: (run) => {
                  setOpen(false);
                  navigate({ to: "/app/runs/$id", params: { id: run.id } });
                },
              }
            );
          }}
        >
          <DialogHeader>
            <DialogTitle>Trigger {workflow.slug}</DialogTitle>
            <DialogDescription>
              Starts one run on the current version.
            </DialogDescription>
          </DialogHeader>
          <Field className="py-4">
            <FieldLabel htmlFor={id}>Input (JSON)</FieldLabel>
            <Textarea
              aria-describedby={invalid ? `${id}-error` : undefined}
              aria-invalid={invalid}
              className="font-mono"
              id={id}
              onChange={(event) => setInput(event.target.value)}
              rows={8}
              value={input}
            />
            {invalid ? (
              <FieldError id={`${id}-error`}>
                This is not valid JSON.
              </FieldError>
            ) : null}
          </Field>
          <DialogFooter>
            <DialogClose render={<Button variant="secondary" />}>
              Cancel
            </DialogClose>
            <Button disabled={invalid || trigger.isPending} type="submit">
              {trigger.isPending ? "Starting..." : "Start run"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
