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
import { SecretInput } from "@setluca/ui/components/secret-input";
import { useId, useState } from "react";
import type { APIKey } from "@/hooks/api/types";
import { useRotateApiKey } from "@/hooks/api/use-api-keys";

const GRACE_OPTIONS = [
  { label: "1 hour", value: 3600 },
  { label: "1 day", value: 86_400 },
  { label: "7 days", value: 604_800 },
] as const;

const DEFAULT_GRACE_SECS = 86_400;

type RotateApiKeyProps = {
  apiKey: Pick<APIKey, "id" | "name"> | null;
  onClose: () => void;
};

/**
 * Makes a new key with the same permissions. The old one works a while longer.
 * It stands outside the table of keys: the table draws its rows again when the
 * new key comes in, and the key is shown only once.
 */
export function RotateApiKey({ apiKey, onClose }: RotateApiKeyProps) {
  const id = useId();
  const rotate = useRotateApiKey();
  const [graceSecs, setGraceSecs] = useState<number>(DEFAULT_GRACE_SECS);
  const [newKey, setNewKey] = useState<string | null>(null);

  return (
    <Dialog
      onOpenChange={(next) => {
        if (!next) {
          setNewKey(null);
          onClose();
        }
      }}
      open={!!apiKey}
    >
      <DialogContent>
        {newKey ? (
          <>
            <DialogHeader>
              <DialogTitle>New key for {apiKey?.name}</DialogTitle>
              <DialogDescription>
                Copy this key now. It will not be shown again.
              </DialogDescription>
            </DialogHeader>
            <div className="py-4">
              <SecretInput
                aria-label="New API key"
                className="font-mono"
                readOnly
                value={newKey}
              />
            </div>
            <DialogFooter>
              <DialogClose render={<Button />}>Done</DialogClose>
            </DialogFooter>
          </>
        ) : (
          <form
            onSubmit={(event) => {
              event.preventDefault();
              if (!apiKey) {
                return;
              }
              rotate.mutate(
                { keyId: apiKey.id, graceSecs },
                {
                  onSuccess: ({ key }) => {
                    setNewKey(key);
                    rotate.reset();
                  },
                }
              );
            }}
          >
            <DialogHeader>
              <DialogTitle>Rotate {apiKey?.name}?</DialogTitle>
              <DialogDescription>
                Makes a new key with the same permissions. Both work until the
                old one ends, so that you can change your code in between.
              </DialogDescription>
            </DialogHeader>
            <Field className="py-4">
              <FieldLabel htmlFor={id}>Keep the old key for</FieldLabel>
              <NativeSelect
                className="w-full"
                id={id}
                onChange={(event) => setGraceSecs(Number(event.target.value))}
                value={String(graceSecs)}
              >
                {GRACE_OPTIONS.map((option) => (
                  <NativeSelectOption
                    key={option.value}
                    value={String(option.value)}
                  >
                    {option.label}
                  </NativeSelectOption>
                ))}
              </NativeSelect>
            </Field>
            <DialogFooter>
              <DialogClose render={<Button variant="secondary" />}>
                Cancel
              </DialogClose>
              <Button disabled={rotate.isPending} type="submit">
                {rotate.isPending ? "Rotating..." : "Rotate key"}
              </Button>
            </DialogFooter>
          </form>
        )}
      </DialogContent>
    </Dialog>
  );
}
