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
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
} from "@setluca/ui/components/field";
import { Input } from "@setluca/ui/components/input";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { PasswordInput } from "@setluca/ui/components/password-input";
import { useId, useState } from "react";
import { useCreateChannel } from "@/hooks/api/use-notification-channels";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlusIcon } from "@/lib/icons";
import {
  CHANNEL_TYPES,
  type ChannelForm,
  type ChannelType,
  newChannel,
} from "@/lib/notification-channel";

const EMPTY_FORM: ChannelForm = {
  name: "",
  type: "slack",
  address: "",
  secret: "",
};

/** The button and the form that add a channel to the project. */
export function CreateChannel() {
  const id = useId();
  const isHydrated = useIsHydrated();
  const create = useCreateChannel();
  const [open, setOpen] = useState(false);
  const [form, setForm] = useState(EMPTY_FORM);
  const [error, setError] = useState<string | null>(null);
  const update = (change: Partial<ChannelForm>) =>
    setForm((current) => ({ ...current, ...change }));
  const { asks, example } = CHANNEL_TYPES[form.type];

  function handleOpenChange(next: boolean) {
    setOpen(next);
    if (!next) {
      // The address must not wait in the page for the next time.
      setForm(EMPTY_FORM);
      setError(null);
      create.reset();
    }
  }

  function submit() {
    const channel = newChannel(form);
    if ("error" in channel) {
      setError(channel.error);
      return;
    }
    setError(null);
    create.mutate(channel, { onSuccess: () => handleOpenChange(false) });
  }

  return (
    <>
      <Button
        disabled={!isHydrated}
        onClick={() => setOpen(true)}
        variant="brand-solid"
      >
        <HugeiconsIcon className="mr-1.5" icon={PlusIcon} size={14} />
        Create channel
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
              <DialogTitle>Create channel</DialogTitle>
              <DialogDescription>
                It gets every notification of this project.
              </DialogDescription>
            </DialogHeader>
            <div className="grid gap-4 py-4">
              <Field>
                <FieldLabel htmlFor={`${id}-name`}>Name</FieldLabel>
                <Input
                  autoFocus
                  id={`${id}-name`}
                  onChange={(event) => update({ name: event.target.value })}
                  value={form.name}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor={`${id}-type`}>Send to</FieldLabel>
                <NativeSelect
                  className="w-full"
                  id={`${id}-type`}
                  onChange={(event) =>
                    update({
                      type: event.target.value as ChannelType,
                      address: "",
                    })
                  }
                  value={form.type}
                >
                  {Object.entries(CHANNEL_TYPES).map(([type, { label }]) => (
                    <NativeSelectOption key={type} value={type}>
                      {label}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
                {form.type === "email" ? (
                  <FieldDescription>
                    Works when your Strait server is set up to send email.
                  </FieldDescription>
                ) : null}
              </Field>
              <Field>
                <FieldLabel htmlFor={`${id}-address`}>{asks}</FieldLabel>
                <Input
                  autoComplete="off"
                  id={`${id}-address`}
                  onChange={(event) => update({ address: event.target.value })}
                  placeholder={example}
                  value={form.address}
                />
              </Field>
              {form.type === "webhook" ? (
                <Field>
                  <FieldLabel htmlFor={`${id}-secret`}>
                    Signing secret (optional)
                  </FieldLabel>
                  <PasswordInput
                    autoComplete="off"
                    id={`${id}-secret`}
                    onChange={(event) => update({ secret: event.target.value })}
                    value={form.secret}
                  />
                </Field>
              ) : null}
              {error ? <FieldError>{error}</FieldError> : null}
            </div>
            <DialogFooter>
              <DialogClose render={<Button variant="secondary" />}>
                Cancel
              </DialogClose>
              <Button disabled={create.isPending} type="submit">
                {create.isPending ? "Creating..." : "Create channel"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}
