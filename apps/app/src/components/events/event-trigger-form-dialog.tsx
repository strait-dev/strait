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
import { Field, FieldError, FieldLabel } from "@setluca/ui/components/field";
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
import type { EventSource, RunKind } from "@/hooks/api/types";
import { useCreateEventTrigger } from "@/hooks/api/use-event-triggers";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlusIcon } from "@/lib/icons";
import { parseJsonField } from "@/lib/json-field";

type Props = { kinds: RunKind[]; sources: EventSource[] };

/** Makes an event trigger: each event of the source starts the target. */
export function EventTriggerFormDialog({ kinds, sources }: Props) {
  const isHydrated = useIsHydrated();
  const createTrigger = useCreateEventTrigger();
  const [open, setOpen] = useState(false);
  const [sourceId, setSourceId] = useState("");
  const [target, setTarget] = useState<TargetChoice>({
    kind: kinds[0],
    id: "",
  });
  const [filter, setFilter] = useState("");
  const [error, setError] = useState<string | null>(null);

  function submit() {
    if (!sourceId) {
      setError("Choose an event source.");
      return;
    }
    if (!target.id) {
      setError("Choose what the event starts.");
      return;
    }
    const filterExpr = parseJsonField(filter);
    if ("error" in filterExpr) {
      setError(`Filter: ${filterExpr.error}`);
      return;
    }
    setError(null);
    createTrigger.mutate(
      {
        event_source_id: sourceId,
        target: { kind: target.kind, id: target.id },
        filter: filterExpr.value,
      },
      {
        onSuccess: () => {
          setOpen(false);
          setFilter("");
          setTarget({ kind: target.kind, id: "" });
        },
      }
    );
  }

  return (
    <>
      <Button
        className="ml-auto"
        disabled={!isHydrated}
        onClick={() => setOpen(true)}
        variant="brand-solid"
      >
        <HugeiconsIcon className="mr-1.5" icon={PlusIcon} size={14} />
        Create event trigger
      </Button>
      <Dialog onOpenChange={setOpen} open={open}>
        <DialogContent className="max-h-[calc(100vh-2rem)] overflow-y-auto">
          <form
            onSubmit={(event) => {
              event.preventDefault();
              submit();
            }}
          >
            <DialogHeader>
              <DialogTitle>Create event trigger</DialogTitle>
              <DialogDescription>
                Starts a run for each event of a source that passes the filter.
              </DialogDescription>
            </DialogHeader>
            <div className="grid gap-4 py-4 sm:grid-cols-2">
              <Field className="sm:col-span-2">
                <FieldLabel htmlFor="event-trigger-source">
                  Event source
                </FieldLabel>
                <NativeSelect
                  className="w-full"
                  id="event-trigger-source"
                  onChange={(event) => setSourceId(event.target.value)}
                  value={sourceId}
                >
                  <NativeSelectOption value="">
                    {sources.length > 0
                      ? "Choose an event source"
                      : "No event source yet"}
                  </NativeSelectOption>
                  {sources.map((source) => (
                    <NativeSelectOption key={source.id} value={source.id}>
                      {source.name}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
              </Field>
              <TargetFields kinds={kinds} onChange={setTarget} value={target} />
              <Field className="sm:col-span-2">
                <FieldLabel htmlFor="event-trigger-filter">
                  Filter, as JSON (optional)
                </FieldLabel>
                <Textarea
                  className="font-mono"
                  id="event-trigger-filter"
                  onChange={(event) => setFilter(event.target.value)}
                  rows={4}
                  value={filter}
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
              <Button disabled={createTrigger.isPending} type="submit">
                {createTrigger.isPending ? "Saving..." : "Create event trigger"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}
