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
} from "@setluca/ui/components/dialog";
import { Field, FieldLabel } from "@setluca/ui/components/field";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { RadioGroup, RadioGroupItem } from "@setluca/ui/components/radio-group";
import { useNavigate } from "@tanstack/react-router";
import { useId, useState } from "react";
import type { ReplayFrom, RunStep, RunSummary } from "@/hooks/api/types";
import { useReplayRun } from "@/hooks/api/use-runs";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { RefreshIcon } from "@/lib/icons";

type Start = ReplayFrom["from"];

const STARTS: { value: Start; label: string; description: string }[] = [
  {
    value: "unfinished",
    label: "Unfinished steps",
    description: "Keeps the results of the steps that completed.",
  },
  {
    value: "start",
    label: "The start",
    description: "Runs every step again.",
  },
  {
    value: "step",
    label: "One step",
    description: "Runs that step and everything after it again.",
  },
];

type ReplayRunProps = {
  run: Pick<RunSummary, "id" | "kind">;
  /** The steps of a pipeline run, to start from one of them. */
  steps: RunStep[];
};

/**
 * Replays a run that ended. A pipeline run can keep the results of its steps,
 * so it asks where to start. A run of any other kind starts from the beginning.
 */
export function ReplayRun({ run, steps }: ReplayRunProps) {
  const id = useId();
  const isHydrated = useIsHydrated();
  const navigate = useNavigate();
  const replayRun = useReplayRun();
  const [open, setOpen] = useState(false);
  const [start, setStart] = useState<Start>("unfinished");
  const [step, setStep] = useState("");
  const chosenStep = step || (steps[0]?.step_ref ?? "");

  const replay = (from: ReplayFrom) =>
    replayRun.mutate(
      { run_id: run.id, from },
      {
        onSuccess: (started) => {
          setOpen(false);
          navigate({ to: "/app/runs/$id", params: { id: started.id } });
        },
      }
    );

  const asksWhere = run.kind === "pipeline";
  const button = (
    <Button
      disabled={!isHydrated || replayRun.isPending}
      onClick={() => (asksWhere ? setOpen(true) : replay({ from: "start" }))}
      variant="outline"
    >
      <HugeiconsIcon className="mr-1.5" icon={RefreshIcon} size={14} />
      {replayRun.isPending ? "Starting..." : "Replay"}
    </Button>
  );
  if (!asksWhere) {
    return button;
  }

  const starts =
    steps.length > 0 ? STARTS : STARTS.filter(({ value }) => value !== "step");
  return (
    <>
      {button}
      <Dialog onOpenChange={setOpen} open={open}>
        <DialogContent>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              replay(
                start === "step"
                  ? { from: "step", step: chosenStep }
                  : { from: start }
              );
            }}
          >
            <DialogHeader>
              <DialogTitle>Replay run</DialogTitle>
              <DialogDescription>
                Starts a new run. This run stays as it is.
              </DialogDescription>
            </DialogHeader>
            <div className="flex flex-col gap-4 py-4">
              <RadioGroup
                aria-label="Replay from"
                onValueChange={(value) => setStart(value as Start)}
                value={start}
              >
                {starts.map((option) => (
                  <label
                    className="flex items-start gap-2 text-sm"
                    htmlFor={`${id}-${option.value}`}
                    key={option.value}
                  >
                    <RadioGroupItem
                      id={`${id}-${option.value}`}
                      value={option.value}
                    />
                    <span className="grid gap-1">
                      <span className="font-medium leading-none">
                        {option.label}
                      </span>
                      <span className="text-muted-foreground">
                        {option.description}
                      </span>
                    </span>
                  </label>
                ))}
              </RadioGroup>
              {start === "step" ? (
                <Field>
                  <FieldLabel htmlFor={`${id}-step-ref`}>Step</FieldLabel>
                  <NativeSelect
                    className="w-full"
                    id={`${id}-step-ref`}
                    onChange={(event) => setStep(event.target.value)}
                    value={chosenStep}
                  >
                    {steps.map(({ id: stepId, step_ref }) => (
                      <NativeSelectOption key={stepId} value={step_ref}>
                        {step_ref}
                      </NativeSelectOption>
                    ))}
                  </NativeSelect>
                </Field>
              ) : null}
            </div>
            <DialogFooter>
              <DialogClose render={<Button variant="secondary" />}>
                Cancel
              </DialogClose>
              <Button disabled={replayRun.isPending} type="submit">
                {replayRun.isPending ? "Starting..." : "Start replay"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}
