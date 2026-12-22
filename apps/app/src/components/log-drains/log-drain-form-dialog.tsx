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
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { PasswordInput } from "@setluca/ui/components/password-input";
import { useState } from "react";
import {
  type CreateLogDrainInput,
  useCreateLogDrain,
} from "@/hooks/api/use-log-drains";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlusIcon } from "@/lib/icons";

type DrainType = CreateLogDrainInput["drain_type"];

export const DRAIN_TYPE_LABELS = {
  http: "HTTP endpoint",
  datadog: "Datadog",
  splunk: "Splunk",
} as const satisfies Record<DrainType, string>;

type FormState = { name: string; type: DrainType; url: string; token: string };

const EMPTY_FORM: FormState = { name: "", type: "http", url: "", token: "" };

/** The call for the form, or what is missing from it. */
export function logDrainInput(
  form: FormState
): CreateLogDrainInput | { error: string } {
  const name = form.name.trim();
  const url = form.url.trim();
  const token = form.token.trim();
  if (!name) {
    return { error: "Enter a name." };
  }
  if (!url) {
    return { error: "Enter the endpoint URL." };
  }
  if (form.type !== "http" && !token) {
    return { error: `${DRAIN_TYPE_LABELS[form.type]} needs a token.` };
  }
  const authType = form.type === "http" ? "bearer" : "token";
  return {
    name,
    drain_type: form.type,
    endpoint_url: url,
    auth_type: token ? authType : "none",
    auth_config: token ? { token } : undefined,
  };
}

export function LogDrainFormDialog() {
  const isHydrated = useIsHydrated();
  const createDrain = useCreateLogDrain();
  const [open, setOpen] = useState(false);
  const [form, setForm] = useState(EMPTY_FORM);
  const [error, setError] = useState<string | null>(null);
  const update = (change: Partial<FormState>) =>
    setForm((current) => ({ ...current, ...change }));

  function handleOpenChange(next: boolean) {
    setOpen(next);
    if (!next) {
      // The token must not wait in the page for the next time.
      setForm(EMPTY_FORM);
      createDrain.reset();
      setError(null);
    }
  }

  function submit() {
    const input = logDrainInput(form);
    if ("error" in input) {
      setError(input.error);
      return;
    }
    setError(null);
    createDrain.mutate(input, { onSuccess: () => handleOpenChange(false) });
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
        Create log drain
      </Button>
      <Dialog onOpenChange={handleOpenChange} open={open}>
        <DialogContent>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              submit();
            }}
          >
            <DialogHeader>
              <DialogTitle>Create log drain</DialogTitle>
              <DialogDescription>
                Sends the log events of every run in this project to an address
                of yours.
              </DialogDescription>
            </DialogHeader>
            <div className="grid gap-4 py-4">
              <Field>
                <FieldLabel htmlFor="log-drain-name">Name</FieldLabel>
                <Input
                  autoFocus
                  id="log-drain-name"
                  onChange={(event) => update({ name: event.target.value })}
                  value={form.name}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor="log-drain-type">Send to</FieldLabel>
                <NativeSelect
                  className="w-full"
                  id="log-drain-type"
                  onChange={(event) =>
                    update({ type: event.target.value as DrainType })
                  }
                  value={form.type}
                >
                  {Object.entries(DRAIN_TYPE_LABELS).map(([type, label]) => (
                    <NativeSelectOption key={type} value={type}>
                      {label}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
              </Field>
              <Field>
                <FieldLabel htmlFor="log-drain-url">Endpoint URL</FieldLabel>
                <Input
                  id="log-drain-url"
                  onChange={(event) => update({ url: event.target.value })}
                  placeholder="https://logs.example.com/ingest"
                  value={form.url}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor="log-drain-token">
                  {form.type === "http" ? "Bearer token (optional)" : "Token"}
                </FieldLabel>
                <PasswordInput
                  autoComplete="off"
                  id="log-drain-token"
                  onChange={(event) => update({ token: event.target.value })}
                  value={form.token}
                />
              </Field>
              {error ? <FieldError>{error}</FieldError> : null}
            </div>
            <DialogFooter>
              <DialogClose render={<Button variant="secondary" />}>
                Cancel
              </DialogClose>
              <Button disabled={createDrain.isPending} type="submit">
                {createDrain.isPending ? "Saving..." : "Create log drain"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}
