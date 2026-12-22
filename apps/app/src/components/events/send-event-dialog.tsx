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
import { Input } from "@setluca/ui/components/input";
import { Textarea } from "@setluca/ui/components/textarea";
import { useState } from "react";
import { useSendEvent } from "@/hooks/api/use-events";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlusIcon } from "@/lib/icons";
import { parseJsonField } from "@/lib/json-field";

const EMPTY_FORM = { source: "", key: "", payload: "", dedupeKey: "" };

/** Sends one event: to the event triggers of a source, to the waits on a key, or both. */
export function SendEventDialog() {
  const isHydrated = useIsHydrated();
  const sendEvent = useSendEvent();
  const [open, setOpen] = useState(false);
  const [form, setForm] = useState(EMPTY_FORM);
  const [error, setError] = useState<string | null>(null);

  const update = (change: Partial<typeof EMPTY_FORM>) =>
    setForm((current) => ({ ...current, ...change }));

  function submit() {
    const source = form.source.trim();
    const key = form.key.trim();
    if (!(source || key)) {
      setError("Enter a source, a key or both.");
      return;
    }
    const payload = parseJsonField(form.payload);
    if ("error" in payload) {
      setError(`Payload: ${payload.error}`);
      return;
    }
    setError(null);
    sendEvent.mutate(
      {
        source: source || undefined,
        key: key || undefined,
        payload: payload.value,
        dedupe_key: form.dedupeKey.trim() || undefined,
      },
      {
        onSuccess: () => {
          setOpen(false);
          setForm(EMPTY_FORM);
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
        Send event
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
              <DialogTitle>Send event</DialogTitle>
              <DialogDescription>
                The source starts the runs of its event triggers. The key wakes
                the runs that wait for it.
              </DialogDescription>
            </DialogHeader>
            <div className="grid gap-4 py-4">
              <Field>
                <FieldLabel htmlFor="event-source">
                  Source (optional)
                </FieldLabel>
                <Input
                  autoFocus
                  id="event-source"
                  onChange={(event) => update({ source: event.target.value })}
                  placeholder="billing"
                  value={form.source}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor="event-key">Key (optional)</FieldLabel>
                <Input
                  id="event-key"
                  onChange={(event) => update({ key: event.target.value })}
                  placeholder="order-42"
                  value={form.key}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor="event-payload">
                  Payload, as JSON (optional)
                </FieldLabel>
                <Textarea
                  className="font-mono"
                  id="event-payload"
                  onChange={(event) => update({ payload: event.target.value })}
                  placeholder={'{ "paid": true }'}
                  rows={5}
                  value={form.payload}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor="event-dedupe-key">
                  Dedupe key (optional)
                </FieldLabel>
                <Input
                  id="event-dedupe-key"
                  onChange={(event) =>
                    update({ dedupeKey: event.target.value })
                  }
                  placeholder="evt-9"
                  value={form.dedupeKey}
                />
              </Field>
              {error ? <FieldError>{error}</FieldError> : null}
            </div>
            <DialogFooter>
              <DialogClose render={<Button variant="secondary" />}>
                Cancel
              </DialogClose>
              <Button disabled={sendEvent.isPending} type="submit">
                {sendEvent.isPending ? "Sending..." : "Send event"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}
