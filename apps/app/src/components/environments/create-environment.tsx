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
  FieldLabel,
} from "@setluca/ui/components/field";
import { Input } from "@setluca/ui/components/input";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { useId, useState } from "react";
import {
  type Environment,
  useCreateEnvironment,
} from "@/hooks/api/use-environments";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlusIcon } from "@/lib/icons";
import { slugify } from "@/lib/slug";

const EMPTY_FORM = { name: "", slug: "", parent: "" };

/** The button and the form that add an environment to the project. */
export function CreateEnvironment({
  environments,
}: {
  environments: Environment[];
}) {
  const id = useId();
  const isHydrated = useIsHydrated();
  const create = useCreateEnvironment();
  const [open, setOpen] = useState(false);
  const [form, setForm] = useState(EMPTY_FORM);
  const name = form.name.trim();
  const slug = form.slug.trim() || slugify(name);

  function handleOpenChange(next: boolean) {
    setOpen(next);
    if (!next) {
      setForm(EMPTY_FORM);
    }
  }

  return (
    <>
      <Button
        disabled={!isHydrated}
        onClick={() => setOpen(true)}
        variant="brand-solid"
      >
        <HugeiconsIcon className="mr-1.5" icon={PlusIcon} size={14} />
        Create environment
      </Button>
      <Dialog onOpenChange={handleOpenChange} open={open}>
        <DialogContent>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              create.mutate(
                { name, slug, parent_id: form.parent || undefined },
                { onSuccess: () => handleOpenChange(false) }
              );
            }}
          >
            <DialogHeader>
              <DialogTitle>Create environment</DialogTitle>
              <DialogDescription>
                Jobs in an environment share its endpoint and its secrets.
              </DialogDescription>
            </DialogHeader>
            <div className="grid gap-4 py-4">
              <Field>
                <FieldLabel htmlFor={`${id}-name`}>Name</FieldLabel>
                <Input
                  autoFocus
                  id={`${id}-name`}
                  onChange={(event) =>
                    setForm({ ...form, name: event.target.value })
                  }
                  value={form.name}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor={`${id}-slug`}>Slug</FieldLabel>
                <Input
                  className="font-mono"
                  id={`${id}-slug`}
                  onChange={(event) =>
                    setForm({ ...form, slug: event.target.value })
                  }
                  placeholder={slug || "preview"}
                  value={form.slug}
                />
                <FieldDescription>
                  Your code and the CLI use it. Made from the name when you
                  leave it empty.
                </FieldDescription>
              </Field>
              <Field>
                <FieldLabel htmlFor={`${id}-parent`}>
                  Takes variables from
                </FieldLabel>
                <NativeSelect
                  className="w-full"
                  id={`${id}-parent`}
                  onChange={(event) =>
                    setForm({ ...form, parent: event.target.value })
                  }
                  value={form.parent}
                >
                  <NativeSelectOption value="">
                    No other environment
                  </NativeSelectOption>
                  {environments.map((environment) => (
                    <NativeSelectOption
                      key={environment.id}
                      value={environment.id}
                    >
                      {environment.name}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
              </Field>
            </div>
            <DialogFooter>
              <DialogClose render={<Button variant="secondary" />}>
                Cancel
              </DialogClose>
              <Button
                disabled={!(name && slug) || create.isPending}
                type="submit"
              >
                {create.isPending ? "Creating..." : "Create environment"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}
