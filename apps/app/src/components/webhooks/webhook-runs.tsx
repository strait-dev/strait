import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Checkbox } from "@setluca/ui/components/checkbox";
import { useState } from "react";
import type { RunKind, WebhookDetail } from "@/hooks/api/types";
import { useUpdateWebhook } from "@/hooks/api/use-webhooks";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { RUN_KIND_LABELS, RUN_KINDS } from "@/lib/status";

/** Which runs the run events of a subscription are about. */
export type RunChoice = { kinds: RunKind[]; topLevelOnly: boolean };

export const EVERY_RUN: RunChoice = {
  kinds: RUN_KINDS,
  topLevelOnly: false,
};

/** The fields of the API. No kind means every kind, also one Strait learns later. */
export function runChoiceFields({ kinds, topLevelOnly }: RunChoice) {
  return {
    kinds: kinds.length === RUN_KINDS.length ? [] : kinds,
    top_level_only: topLevelOnly,
  };
}

function runChoiceOf(webhook: WebhookDetail): RunChoice {
  const asked = webhook.kinds ?? [];
  return {
    kinds:
      asked.length === 0
        ? RUN_KINDS
        : RUN_KINDS.filter((kind) => asked.includes(kind)),
    topLevelOnly: webhook.top_level_only,
  };
}

type RunChoiceFieldsProps = {
  disabled: boolean;
  onChange: (choice: RunChoice) => void;
  value: RunChoice;
};

export function RunChoiceFields({
  disabled,
  onChange,
  value,
}: RunChoiceFieldsProps) {
  return (
    <>
      <fieldset className="flex flex-wrap gap-4">
        <legend className="sr-only">Kinds of run</legend>
        {RUN_KINDS.map((kind) => (
          <label
            className="flex items-center gap-2 text-sm"
            htmlFor={`kind-${kind}`}
            key={kind}
          >
            <Checkbox
              checked={value.kinds.includes(kind)}
              disabled={disabled}
              id={`kind-${kind}`}
              onCheckedChange={(checked) =>
                onChange({
                  ...value,
                  kinds: RUN_KINDS.filter((known) =>
                    known === kind ? !!checked : value.kinds.includes(known)
                  ),
                })
              }
            />
            {RUN_KIND_LABELS[kind]} runs
          </label>
        ))}
      </fieldset>
      <label
        className="flex items-center gap-2 text-sm"
        htmlFor="top-level-only"
      >
        <Checkbox
          checked={value.topLevelOnly}
          disabled={disabled}
          id="top-level-only"
          onCheckedChange={(checked) =>
            onChange({ ...value, topLevelOnly: !!checked })
          }
        />
        Leave out runs that another run started, such as the steps of a pipeline
      </label>
    </>
  );
}

/** Shows which runs a subscription is about, and changes it. */
export function WebhookRunsCard({
  canWrite,
  webhook,
}: {
  canWrite: boolean;
  webhook: WebhookDetail;
}) {
  const isHydrated = useIsHydrated();
  const updateWebhook = useUpdateWebhook();
  const [changed, setChanged] = useState<RunChoice | null>(null);
  const choice = changed ?? runChoiceOf(webhook);

  return (
    <Card className="md:col-span-2">
      <CardHeader>
        <CardTitle>Runs</CardTitle>
        <CardDescription>
          Which runs the run events are about. The other events do not look at
          this.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        <RunChoiceFields
          disabled={!(isHydrated && canWrite) || updateWebhook.isPending}
          onChange={setChanged}
          value={choice}
        />
        {canWrite ? (
          <div>
            <Button
              disabled={
                !changed ||
                changed.kinds.length === 0 ||
                updateWebhook.isPending
              }
              onClick={() =>
                updateWebhook.mutate(
                  { id: webhook.id, ...runChoiceFields(choice) },
                  { onSuccess: () => setChanged(null) }
                )
              }
              variant="outline"
            >
              {updateWebhook.isPending ? "Saving..." : "Save"}
            </Button>
          </div>
        ) : null}
      </CardContent>
    </Card>
  );
}
