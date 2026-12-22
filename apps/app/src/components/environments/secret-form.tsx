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
import { PasswordInput } from "@setluca/ui/components/password-input";
import { useId, useState } from "react";
import type { Job } from "@/hooks/api/types";
import {
  type Secret,
  useCreateSecret,
  useReplaceSecret,
} from "@/hooks/api/use-secrets";

/** A new secret, or one whose value is replaced. */
export type SecretTarget = "new" | Secret;

type SecretFormProps = {
  /** A variable reaches every job of the environment, so it asks for more. */
  canWriteVariables: boolean;
  environmentId: string;
  jobs: Pick<Job, "id" | "name">[];
  onClose: () => void;
  target: SecretTarget;
};

function whereItGoes(jobId: string, key: string): string {
  return jobId
    ? `Each HTTP call of the job carries it as X-Secret-${key || "NAME"}.`
    : "Strait reads only ENDPOINT_URL, which replaces the endpoint of the jobs here that have no secret.";
}

/** Saves a secret. The value goes in and never comes back. */
export function SecretForm({
  canWriteVariables,
  environmentId,
  jobs,
  onClose,
  target,
}: SecretFormProps) {
  const id = useId();
  const create = useCreateSecret();
  const replace = useReplaceSecret();
  const current = target === "new" ? undefined : target;
  const [key, setKey] = useState(current?.secret_key ?? "");
  const [value, setValue] = useState("");
  const [jobId, setJobId] = useState(
    current?.job_id ?? (canWriteVariables ? "" : (jobs[0]?.id ?? ""))
  );
  const isPending = create.isPending || replace.isPending;
  const isComplete = key.trim() && value && (jobId || canWriteVariables);

  function submit() {
    const options = { onSuccess: onClose };
    if (current) {
      replace.mutate({ id: current.id, value }, options);
      return;
    }
    create.mutate(
      { environmentId, jobId: jobId || undefined, key: key.trim(), value },
      options
    );
  }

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
            submit();
          }}
        >
          <DialogHeader>
            <DialogTitle>
              {current ? `Replace ${current.secret_key}` : "Add secret"}
            </DialogTitle>
            <DialogDescription>
              The value is encrypted, and nobody can read it here again.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-4 py-4">
            {current ? null : (
              <>
                <Field>
                  <FieldLabel htmlFor={`${id}-job`}>For</FieldLabel>
                  <NativeSelect
                    className="w-full"
                    id={`${id}-job`}
                    onChange={(event) => setJobId(event.target.value)}
                    value={jobId}
                  >
                    {canWriteVariables ? (
                      <NativeSelectOption value="">
                        The environment
                      </NativeSelectOption>
                    ) : null}
                    {jobs.map((job) => (
                      <NativeSelectOption key={job.id} value={job.id}>
                        Job: {job.name}
                      </NativeSelectOption>
                    ))}
                  </NativeSelect>
                  <FieldDescription>
                    {whereItGoes(jobId, key.trim())}
                  </FieldDescription>
                </Field>
                <Field>
                  <FieldLabel htmlFor={`${id}-key`}>Name</FieldLabel>
                  <Input
                    className="font-mono"
                    id={`${id}-key`}
                    onChange={(event) => setKey(event.target.value)}
                    placeholder={jobId ? "API_TOKEN" : "ENDPOINT_URL"}
                    value={key}
                  />
                </Field>
              </>
            )}
            <Field>
              <FieldLabel htmlFor={`${id}-value`}>
                {current ? "New value" : "Value"}
              </FieldLabel>
              <PasswordInput
                autoComplete="off"
                id={`${id}-value`}
                onChange={(event) => setValue(event.target.value)}
                value={value}
              />
            </Field>
          </div>
          <DialogFooter>
            <DialogClose render={<Button variant="secondary" />}>
              Cancel
            </DialogClose>
            <Button disabled={!isComplete || isPending} type="submit">
              {isPending ? "Saving..." : "Save"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
