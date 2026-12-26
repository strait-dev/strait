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
import { Field, FieldError, FieldLabel } from "@setluca/ui/components/field";
import { Input } from "@setluca/ui/components/input";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { Textarea } from "@setluca/ui/components/textarea";
import { useState } from "react";
import {
  type TargetChoice,
  TargetFields,
} from "@/components/common/target-fields";
import {
  CODE_SCHEDULE_PREFIX,
  CodeScheduleNotice,
} from "@/components/schedules/code-schedule";
import type { RunKind, Schedule } from "@/hooks/api/types";
import {
  type ChangeScheduleInput,
  type CreateScheduleInput,
  useChangeSchedule,
  useCreateSchedule,
} from "@/hooks/api/use-schedules";
import { apiErrorText } from "@/lib/api-error-status";
import { parseJsonField } from "@/lib/json-field";

type OverlapPolicy = Schedule["overlap_policy"];

export const OVERLAP_LABELS = {
  allow: "Start the new run too",
  skip: "Skip the new run",
  cancel_running: "Cancel the old run",
} as const satisfies Record<OverlapPolicy, string>;

const DEFAULT_CRON = "0 9 * * *";
const PAYLOAD_ROWS = 4;

type FormState = {
  name: string;
  cron: string;
  timezone: string;
  overlap: OverlapPolicy;
  payload: string;
};

const formOf = (schedule?: Schedule): FormState => ({
  name: schedule?.name ?? "",
  cron: schedule?.cron ?? DEFAULT_CRON,
  timezone: schedule?.timezone ?? "",
  overlap: schedule?.overlap_policy ?? "allow",
  payload:
    schedule?.payload === undefined || schedule.payload === null
      ? ""
      : JSON.stringify(schedule.payload, null, 2),
});

type ScheduleFields = Omit<CreateScheduleInput, "target">;

/** The fields for the API, or what is wrong with the form. */
export function scheduleFields(
  form: FormState
): ScheduleFields | { error: string } {
  const name = form.name.trim();
  const cron = form.cron.trim();
  if (!name) {
    return { error: "Enter a name." };
  }
  if (!cron) {
    return { error: "Enter a cron expression." };
  }
  const payload = parseJsonField(form.payload);
  if ("error" in payload) {
    return { error: `Payload: ${payload.error}` };
  }
  return {
    name,
    cron,
    timezone: form.timezone.trim(),
    overlap_policy: form.overlap,
    payload: payload.value,
  };
}

/** Only what the person changed, so that nobody else's change is undone. */
export function scheduleChange(
  schedule: Schedule,
  fields: ScheduleFields
): ChangeScheduleInput {
  const before = scheduleFields(formOf(schedule)) as ScheduleFields;
  const change = Object.fromEntries(
    Object.entries(fields).filter(
      ([field, value]) =>
        JSON.stringify(value) !==
        JSON.stringify(before[field as keyof ScheduleFields])
    )
  );
  // Null takes the payload away. A field that is not sent stays as it is.
  return "payload" in change && change.payload === undefined
    ? { ...change, payload: null }
    : change;
}

type ScheduleFormDialogProps = {
  /** The kinds of target that the person may schedule. */
  kinds: RunKind[];
  onClose: () => void;
  /** The schedule to change. Without one the form makes a schedule. */
  schedule?: Schedule;
  /** The target the form starts with. */
  target?: TargetChoice;
};

export function ScheduleFormDialog({
  kinds,
  onClose,
  schedule,
  target: initialTarget,
}: ScheduleFormDialogProps) {
  const createSchedule = useCreateSchedule();
  const changeSchedule = useChangeSchedule();
  const [form, setForm] = useState(() => formOf(schedule));
  const [target, setTarget] = useState<TargetChoice>(
    initialTarget ?? { kind: kinds[0], id: "" }
  );
  const [error, setError] = useState<string | null>(null);
  const isPending = createSchedule.isPending || changeSchedule.isPending;
  const update = (change: Partial<FormState>) =>
    setForm((current) => ({ ...current, ...change }));

  function submit() {
    const fields = scheduleFields(form);
    if ("error" in fields) {
      setError(fields.error);
      return;
    }
    if (!(schedule || target.id)) {
      setError("Choose what the schedule starts.");
      return;
    }
    const takesCodeName =
      fields.name.startsWith(CODE_SCHEDULE_PREFIX) &&
      fields.name !== schedule?.name;
    if (takesCodeName) {
      setError(
        `Choose a name that does not start with "${CODE_SCHEDULE_PREFIX}". Such names are for the schedules of your code.`
      );
      return;
    }
    setError(null);
    const answered = {
      onSuccess: onClose,
      onError: (failure: unknown) =>
        setError(
          apiErrorText(failure) ?? "The schedule was not saved. Try again."
        ),
    };
    if (schedule) {
      changeSchedule.mutate(
        { id: schedule.id, change: scheduleChange(schedule, fields) },
        answered
      );
    } else {
      createSchedule.mutate({ ...fields, target }, answered);
    }
  }

  const submitLabel = schedule ? "Save schedule" : "Create schedule";
  return (
    <Dialog
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open
    >
      <DialogContent className="max-h-[calc(100vh-2rem)] overflow-y-auto sm:max-w-2xl">
        <form
          onSubmit={(event) => {
            event.preventDefault();
            submit();
          }}
        >
          <DialogHeader>
            <DialogTitle>
              {schedule ? "Edit schedule" : "Create schedule"}
            </DialogTitle>
            <DialogDescription>
              Starts a run of its target at each time of the cron expression.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-4 py-4 sm:grid-cols-2">
            {schedule?.declared_in_code ? (
              <CodeScheduleNotice className="sm:col-span-2" />
            ) : null}
            <Field className="sm:col-span-2">
              <FieldLabel htmlFor="schedule-name">Name</FieldLabel>
              <Input
                autoFocus
                id="schedule-name"
                onChange={(event) => update({ name: event.target.value })}
                placeholder="Every morning"
                readOnly={schedule?.declared_in_code}
                value={form.name}
              />
            </Field>
            {schedule ? null : (
              <TargetFields kinds={kinds} onChange={setTarget} value={target} />
            )}
            <Field>
              <FieldLabel htmlFor="schedule-cron">Cron</FieldLabel>
              <Input
                className="font-mono"
                id="schedule-cron"
                onChange={(event) => update({ cron: event.target.value })}
                placeholder={DEFAULT_CRON}
                value={form.cron}
              />
            </Field>
            <Field>
              <FieldLabel htmlFor="schedule-timezone">
                Timezone (optional)
              </FieldLabel>
              <Input
                id="schedule-timezone"
                list="schedule-timezones"
                onChange={(event) => update({ timezone: event.target.value })}
                placeholder="That of the project"
                value={form.timezone}
              />
              <datalist id="schedule-timezones">
                {Intl.supportedValuesOf("timeZone").map((zone) => (
                  <option key={zone} value={zone} />
                ))}
              </datalist>
            </Field>
            <Field className="sm:col-span-2">
              <FieldLabel htmlFor="schedule-overlap">
                Overlap: when the run before it still runs
              </FieldLabel>
              <NativeSelect
                className="w-full"
                id="schedule-overlap"
                onChange={(event) =>
                  update({ overlap: event.target.value as OverlapPolicy })
                }
                value={form.overlap}
              >
                {Object.entries(OVERLAP_LABELS).map(([policy, label]) => (
                  <NativeSelectOption key={policy} value={policy}>
                    {label}
                  </NativeSelectOption>
                ))}
              </NativeSelect>
            </Field>
            <Field className="sm:col-span-2">
              <FieldLabel htmlFor="schedule-payload">
                Payload, as JSON (optional)
              </FieldLabel>
              <Textarea
                className="font-mono"
                id="schedule-payload"
                onChange={(event) => update({ payload: event.target.value })}
                rows={PAYLOAD_ROWS}
                value={form.payload}
              />
            </Field>
            {error ? (
              <FieldError className="sm:col-span-2">{error}</FieldError>
            ) : null}
          </div>
          <DialogFooter>
            <DialogClose render={<Button variant="secondary" />}>
              Cancel
            </DialogClose>
            <Button disabled={isPending} type="submit">
              {isPending ? "Saving…" : submitLabel}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
