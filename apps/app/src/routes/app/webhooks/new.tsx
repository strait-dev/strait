import { HugeiconsIcon } from "@hugeicons/react";
import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@strait/ui/components/alert";
import { Button } from "@strait/ui/components/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@strait/ui/components/card";
import { Field, FieldError, FieldLabel } from "@strait/ui/components/field";
import { Input } from "@strait/ui/components/input";
import { SecretInput } from "@strait/ui/components/secret-input";
import { Shell } from "@strait/ui/components/shell";
import { Spinner } from "@strait/ui/components/spinner";
import { toast } from "@strait/ui/components/toast";
import { createFileRoute, Link, useRouter } from "@tanstack/react-router";
import { useState } from "react";
import { z } from "zod/v4";
import ErrorComponent from "@/components/common/error-component";
import {
  EVERY_RUN,
  RunChoiceFields,
  runChoiceFields,
} from "@/components/webhooks/webhook-runs";
import {
  type CreateWebhookResult,
  useCreateWebhook,
} from "@/hooks/api/use-webhooks";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { CheckIcon, ChevronLeftIcon, PlusIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import { RUN_KINDS } from "@/lib/status";

const EVENTS = [
  {
    value: "run.completed",
    label: "Run completed",
    description: "Fired when a run completes",
  },
  {
    value: "run.failed",
    label: "Run failed",
    description: "Fired when a run fails, also when it becomes a dead letter",
  },
  {
    value: "run.timed_out",
    label: "Run timed out",
    description: "Fired when a run goes over its timeout",
  },
  {
    value: "run.canceled",
    label: "Run canceled",
    description: "Fired when a run is canceled or expires before it starts",
  },
  {
    value: "undo.completed",
    label: "Undo completed",
    description: "Fired when every undo job of a pipeline run completed",
  },
  {
    value: "undo.failed",
    label: "Undo failed",
    description: "Fired when an undo job of a pipeline run failed",
  },
  {
    value: "slo.budget_warning",
    label: "SLO budget warning",
    description: "Fired when SLO error budget is running low",
  },
  {
    value: "approval.requested",
    label: "Approval requested",
    description: "Fired when an approval starts to wait for an answer",
  },
  {
    value: "approval.escalated",
    label: "Approval escalated",
    description: "Fired when the escalation list may answer an approval",
  },
  {
    value: "approval.approved",
    label: "Approval approved",
    description: "Fired when an approval is approved",
  },
  {
    value: "approval.rejected",
    label: "Approval rejected",
    description: "Fired when an approval is rejected",
  },
  {
    value: "approval.expired",
    label: "Approval expired",
    description: "Fired when nobody answered an approval in time",
  },
  {
    value: "approval.canceled",
    label: "Approval canceled",
    description: "Fired when the run of an approval ended first",
  },
  {
    value: "run.version_held",
    label: "Run held",
    description:
      "Fired when a workflow run is paused because its code version is gone",
  },
  {
    value: "cleanup.failed",
    label: "Workflow cleanup failed",
    description: "Fired when a cleanup run ends and leaves a cleanup undone",
  },
] as const;

const createWebhookSchema = z.object({
  webhook_url: z.url("Must be a valid URL"),
  event_types: z.array(z.string()).min(1, "Select at least one event type"),
  kinds: z.array(z.enum(RUN_KINDS)).min(1, "Select at least one kind of run"),
  topLevelOnly: z.boolean(),
});

export const Route = createFileRoute("/app/webhooks/new")({
  head: () => ({ meta: seo({ title: "New webhook" }) }),
  errorComponent: ErrorComponent,
  component: CreateWebhookPage,
});

function CreateWebhookPage() {
  const createWebhook = useCreateWebhook();
  const router = useRouter();
  const [createdWebhook, setCreatedWebhook] =
    useState<CreateWebhookResult | null>(null);
  const [webhookURL, setWebhookURL] = useState("");
  const [eventTypes, setEventTypes] = useState<string[]>([]);
  const [runChoice, setRunChoice] = useState(EVERY_RUN);
  const [formError, setFormError] = useState<string | null>(null);
  const isHydrated = useIsHydrated();

  function handleSubmit() {
    const parsed = createWebhookSchema.safeParse({
      webhook_url: webhookURL,
      event_types: eventTypes,
      ...runChoice,
    });
    if (!parsed.success) {
      setFormError(z.prettifyError(parsed.error));
      return;
    }

    setFormError(null);
    toast.promise(
      (async () => {
        const result = await createWebhook.mutateAsync({
          webhook_url: parsed.data.webhook_url,
          event_types: parsed.data.event_types,
          ...runChoiceFields(parsed.data),
        });
        setCreatedWebhook(result);
        setWebhookURL("");
        setEventTypes([]);
        setRunChoice(EVERY_RUN);
      })(),
      {
        loading: "Creating webhook...",
        success: "Webhook created. Copy the signing secret now.",
        error: "Failed to create webhook. Please try again.",
      }
    );
  }

  function setEventType(eventType: string, checked: boolean) {
    const hasEventType = eventTypes.includes(eventType);
    if (checked && !hasEventType) {
      setEventTypes([...eventTypes, eventType]);
      return;
    }
    if (!checked && hasEventType) {
      setEventTypes(eventTypes.filter((t) => t !== eventType));
    }
  }

  return (
    <Shell>
      <div className="mb-6 flex items-center gap-3">
        <Button render={<Link to="/app/webhooks" />} variant="ghost">
          <HugeiconsIcon icon={ChevronLeftIcon} size={14} />
        </Button>
        <h1 className="text-balance font-normal text-xl tracking-tight">
          Create webhook
        </h1>
      </div>

      {createdWebhook && (
        <Alert className="mx-auto mb-6 max-w-2xl" variant="success">
          <HugeiconsIcon className="size-4" icon={CheckIcon} />
          <AlertTitle>Webhook created</AlertTitle>
          <AlertDescription>
            Copy this signing secret now. It will not be shown again.
            <SecretInput
              aria-label="Webhook signing secret"
              className="mt-3 font-mono"
              readOnly
              value={createdWebhook.signing_secret}
            />
          </AlertDescription>
          <div className="col-start-2 mt-4 flex flex-wrap justify-end gap-3">
            <Button
              onClick={() =>
                router.navigate({
                  to: "/app/webhooks/$id",
                  params: { id: createdWebhook.id },
                })
              }
            >
              View webhook
            </Button>
          </div>
        </Alert>
      )}

      <form
        className="mx-auto max-w-2xl space-y-6"
        onSubmit={(e) => {
          e.preventDefault();
          handleSubmit();
        }}
      >
        <Card>
          <CardHeader>
            <CardTitle>Endpoint</CardTitle>
            <CardDescription>
              The URL that will receive HTTP POST notifications for subscribed
              events.
            </CardDescription>
          </CardHeader>
          <CardContent>
            <Field>
              <FieldLabel htmlFor="webhook_url">URL</FieldLabel>
              <Input
                aria-describedby={formError ? "webhook-form-error" : undefined}
                aria-invalid={!!formError}
                disabled={!isHydrated}
                id="webhook_url"
                onChange={(e) => setWebhookURL(e.target.value)}
                placeholder="https://example.com/webhooks/strait"
                value={webhookURL}
              />
            </Field>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Event types</CardTitle>
            <CardDescription>
              Choose which events should trigger a delivery to your endpoint.
            </CardDescription>
          </CardHeader>
          <CardContent>
            <Field>
              <div className="grid gap-2">
                {EVENTS.map((event) => {
                  const checked = eventTypes.includes(event.value);
                  return (
                    <label
                      className="relative flex w-full cursor-pointer items-start gap-2 rounded-md border border-input p-4 shadow-black/5 shadow-sm has-[:checked]:border-ring"
                      htmlFor={`event-type-${event.value}`}
                      key={event.value}
                    >
                      <input
                        checked={checked}
                        className="mt-0.5 size-4 shrink-0 accent-primary"
                        disabled={!isHydrated}
                        id={`event-type-${event.value}`}
                        onChange={(changeEvent) =>
                          setEventType(event.value, changeEvent.target.checked)
                        }
                        type="checkbox"
                      />
                      <span className="grid grow gap-2">
                        <span className="font-medium text-sm leading-none">
                          {event.label}
                        </span>
                        <span className="text-muted-foreground text-sm">
                          {event.description}
                        </span>
                      </span>
                    </label>
                  );
                })}
              </div>
              {formError && (
                <FieldError className="mt-2" id="webhook-form-error">
                  {formError}
                </FieldError>
              )}
            </Field>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Runs</CardTitle>
            <CardDescription>
              Choose which runs the run events are about. The other events do
              not look at this.
            </CardDescription>
          </CardHeader>
          <CardContent className="flex flex-col gap-4">
            <RunChoiceFields
              disabled={!isHydrated}
              onChange={setRunChoice}
              value={runChoice}
            />
          </CardContent>
        </Card>

        <div className="flex justify-end gap-3">
          <Button render={<Link to="/app/webhooks" />} variant="secondary">
            Cancel
          </Button>
          <Button
            disabled={!isHydrated || createWebhook.isPending}
            onClick={() => handleSubmit()}
            type="button"
          >
            {createWebhook.isPending ? (
              <Spinner />
            ) : (
              <HugeiconsIcon className="size-4" icon={PlusIcon} />
            )}
            Create webhook
          </Button>
        </div>
      </form>
    </Shell>
  );
}
