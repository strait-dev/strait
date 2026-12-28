import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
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
import { type ReactNode, useId, useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import InlineError from "@/components/common/inline-error";
import { useIsHydrated } from "@/hooks/use-is-hydrated";

/** What the API tells of a signing secret. It gives the secret one time, when it is made. */
export type SigningSecretDates = {
  created_at: string;
  rotated_at: string | null;
  previous_expires_at: string | null;
};

type Rotate = {
  mutate: (
    grace: { grace_period_secs: number },
    options: { onSuccess: (made: { secret: string }) => void }
  ) => void;
  reset: () => void;
  isPending: boolean;
};

type SigningSecretCardProps = SecretBodyProps & {
  description: ReactNode;
  /** What the secret belongs to. A new secret on the screen goes away when it changes. */
  scope?: string;
  /** Shown above the secret, such as the choice of the scope. */
  children?: ReactNode;
};

type SecretBodyProps = {
  title: string;
  /** The name of the secret, for its field and the dialogs. */
  name: string;
  /** Said when there is no secret. */
  none: string;
  /** What signs with both secrets after a rotation, such as "each webhook". */
  signed: string;
  secret: {
    data?: SigningSecretDates | null;
    isError: boolean;
    refetch: () => unknown;
  };
  rotate: Rotate;
  canChange: boolean;
  /** Left out for a secret that cannot be deleted. */
  remove?: { mutate: () => void; isPending: boolean; description: string };
};

const GRACE_OPTIONS = [
  { label: "1 hour", value: 3600 },
  { label: "1 day", value: 86_400 },
  { label: "7 days", value: 604_800 },
  { label: "None, end it now", value: 0 },
] as const;

const DEFAULT_GRACE_SECS = 86_400;

const when = (iso: string) =>
  new Date(iso).toLocaleString("en-US", {
    dateStyle: "medium",
    timeStyle: "short",
    timeZone: "UTC",
  });

function secretDates(dates: SigningSecretDates): string {
  const parts = [`Created ${when(dates.created_at)} UTC.`];
  if (dates.rotated_at) {
    parts.push(`Last rotated ${when(dates.rotated_at)} UTC.`);
  }
  if (dates.previous_expires_at) {
    parts.push(
      `The old secret also signs until ${when(dates.previous_expires_at)} UTC.`
    );
  }
  return parts.join(" ");
}

/** A signing secret: when it was made, and how to make, rotate and end it. */
export function SigningSecretCard({
  children,
  description,
  scope = "",
  ...secret
}: SigningSecretCardProps) {
  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>{secret.title}</CardTitle>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {children}
        <SecretBody key={scope} {...secret} />
      </CardContent>
    </Card>
  );
}

function SecretBody({
  title,
  name,
  none,
  signed,
  secret: { data, isError, refetch },
  rotate,
  canChange,
  remove,
}: SecretBodyProps) {
  const isHydrated = useIsHydrated();
  const graceId = useId();
  const [open, setOpen] = useState(false);
  const [isDeleting, setIsDeleting] = useState(false);
  const [graceSecs, setGraceSecs] = useState(DEFAULT_GRACE_SECS);
  const [made, setMade] = useState<string | null>(null);
  const hasSecret = !!data;

  function submit(grace: number) {
    rotate.mutate(
      { grace_period_secs: grace },
      {
        onSuccess: ({ secret }) => {
          setMade(secret);
          setOpen(false);
          rotate.reset();
        },
      }
    );
  }

  return (
    <>
      {isError ? (
        <InlineError
          message="Unable to load the dates of the secret. Try again."
          onRetry={() => refetch()}
        />
      ) : null}
      {data === undefined ? null : (
        <p className="text-muted-foreground text-sm">
          {data ? secretDates(data) : none}
        </p>
      )}
      {made ? (
        <Alert variant="success">
          <AlertTitle>New secret</AlertTitle>
          <AlertDescription>
            Copy this secret now. It will not be shown again.
            <SecretInput
              aria-label={title}
              className="mt-3 font-mono"
              readOnly
              value={made}
            />
            <div className="mt-3 flex justify-end">
              <Button onClick={() => setMade(null)} variant="outline">
                Done
              </Button>
            </div>
          </AlertDescription>
        </Alert>
      ) : null}
      {canChange && data !== undefined ? (
        <div className="flex gap-2">
          <Button
            disabled={!isHydrated || rotate.isPending}
            onClick={() =>
              hasSecret ? setOpen(true) : submit(DEFAULT_GRACE_SECS)
            }
            variant="outline"
          >
            {hasSecret ? "Rotate secret" : "Create secret"}
          </Button>
          {remove && hasSecret ? (
            <Button
              disabled={!isHydrated || remove.isPending}
              onClick={() => setIsDeleting(true)}
              variant="destructive"
            >
              Delete secret
            </Button>
          ) : null}
        </div>
      ) : null}
      <Dialog onOpenChange={setOpen} open={open}>
        <DialogContent>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              submit(graceSecs);
            }}
          >
            <DialogHeader>
              <DialogTitle>Rotate the {name}?</DialogTitle>
              <DialogDescription>
                Makes a new secret. Until the old one ends, {signed} is signed
                with both, so that you can change your code in between.
              </DialogDescription>
            </DialogHeader>
            <Field className="py-4">
              <FieldLabel htmlFor={graceId}>Keep the old secret for</FieldLabel>
              <NativeSelect
                className="w-full"
                id={graceId}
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
                {rotate.isPending ? "Rotating…" : "Rotate secret"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
      {remove ? (
        <ConfirmDelete
          action="Delete secret"
          description={remove.description}
          onClose={() => setIsDeleting(false)}
          onConfirm={() => {
            setMade(null);
            remove.mutate();
          }}
          open={isDeleting}
          title={`Delete the ${name}?`}
        />
      ) : null}
    </>
  );
}
