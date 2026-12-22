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
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import InlineError from "@/components/common/inline-error";
import {
  projectWebhookSecretQueryOptions,
  type RotatedWebhookSecret,
  useRotateProjectWebhookSecret,
  type WebhookSecretDates,
} from "@/hooks/api/use-webhooks";
import { useIsHydrated } from "@/hooks/use-is-hydrated";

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

function secretDates(dates: WebhookSecretDates): string {
  const parts = [`Created ${when(dates.created_at)} UTC.`];
  if (dates.rotated_at) {
    parts.push(`Last rotated ${when(dates.rotated_at)} UTC.`);
  }
  if (dates.previous_expires_at) {
    parts.push(
      `The secret before it signs too until ${when(dates.previous_expires_at)} UTC.`
    );
  }
  return parts.join(" ");
}

/** The secret that signs the webhooks of jobs and of waits in this project. */
export function ProjectWebhookSecret({ canRotate }: { canRotate: boolean }) {
  const isHydrated = useIsHydrated();
  const { data, isError, refetch } = useQuery({
    ...projectWebhookSecretQueryOptions(),
    throwOnError: false,
  });
  const rotate = useRotateProjectWebhookSecret();
  const [open, setOpen] = useState(false);
  const [graceSecs, setGraceSecs] = useState(DEFAULT_GRACE_SECS);
  const [made, setMade] = useState<RotatedWebhookSecret | null>(null);
  const hasSecret = !!data;

  function submit(grace: number) {
    rotate.mutate(
      { grace_period_secs: grace },
      {
        onSuccess: (secret) => {
          setMade(secret);
          setOpen(false);
          rotate.reset();
        },
      }
    );
  }

  return (
    <Card className="mt-6">
      <CardHeader>
        <CardTitle>Webhook secret of the project</CardTitle>
        <CardDescription>
          Signs the webhooks of your jobs and of runs that wait for an event. A
          subscription has a secret of its own.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {isError ? (
          <InlineError
            message="The dates of the secret could not be read"
            onRetry={() => refetch()}
          />
        ) : null}
        {data === undefined ? null : (
          <p className="text-muted-foreground text-sm">
            {data
              ? secretDates(data)
              : "This project has no secret yet, so these webhooks are not signed."}
          </p>
        )}
        {made ? (
          <Alert variant="success">
            <AlertTitle>New secret</AlertTitle>
            <AlertDescription>
              Copy this secret now. It will not be shown again.
              <SecretInput
                aria-label="Webhook secret of the project"
                className="mt-3 font-mono"
                readOnly
                value={made.secret}
              />
              <div className="mt-3 flex justify-end">
                <Button onClick={() => setMade(null)} variant="outline">
                  Done
                </Button>
              </div>
            </AlertDescription>
          </Alert>
        ) : null}
        {canRotate && data !== undefined ? (
          <div>
            <Button
              disabled={!isHydrated || rotate.isPending}
              onClick={() => (hasSecret ? setOpen(true) : submit(0))}
              variant="outline"
            >
              {hasSecret ? "Rotate secret" : "Create secret"}
            </Button>
          </div>
        ) : null}
      </CardContent>
      <Dialog onOpenChange={setOpen} open={open}>
        <DialogContent>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              submit(graceSecs);
            }}
          >
            <DialogHeader>
              <DialogTitle>Rotate the webhook secret?</DialogTitle>
              <DialogDescription>
                Makes a new secret. Until the old one ends, each webhook is
                signed with both, so that you can change your code in between.
              </DialogDescription>
            </DialogHeader>
            <Field className="py-4">
              <FieldLabel htmlFor="webhook-secret-grace">
                Keep the old secret for
              </FieldLabel>
              <NativeSelect
                className="w-full"
                id="webhook-secret-grace"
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
                {rotate.isPending ? "Rotating..." : "Rotate secret"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </Card>
  );
}
