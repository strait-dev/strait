import { Field, FieldLabel } from "@setluca/ui/components/field";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { useId } from "react";
import type { RunKind } from "@/hooks/api/types";
import { useTargets } from "@/hooks/api/use-targets";
import { RUN_KIND_LABELS } from "@/lib/status";

export type TargetChoice = { kind: RunKind; id: string };

type TargetFieldsProps = {
  /** The kinds to offer, which are those the person may start. */
  kinds: RunKind[];
  onChange: (target: TargetChoice) => void;
  value: TargetChoice;
};

/** Picks the job, the pipeline or the workflow that something starts. */
export function TargetFields({ kinds, onChange, value }: TargetFieldsProps) {
  const id = useId();
  const targets = useTargets(kinds)[value.kind];
  const kindLabel = RUN_KIND_LABELS[value.kind];
  return (
    <>
      <Field>
        <FieldLabel htmlFor={`${id}-kind`}>Starts a</FieldLabel>
        <NativeSelect
          className="w-full"
          id={`${id}-kind`}
          onChange={(event) =>
            onChange({ kind: event.target.value as RunKind, id: "" })
          }
          value={value.kind}
        >
          {kinds.map((kind) => (
            <NativeSelectOption key={kind} value={kind}>
              {RUN_KIND_LABELS[kind]}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </Field>
      <Field>
        <FieldLabel htmlFor={`${id}-target`}>{kindLabel}</FieldLabel>
        <NativeSelect
          className="w-full"
          id={`${id}-target`}
          onChange={(event) =>
            onChange({ kind: value.kind, id: event.target.value })
          }
          value={value.id}
        >
          <NativeSelectOption value="">
            {targets.length > 0
              ? `Choose a ${kindLabel.toLowerCase()}`
              : `No ${kindLabel.toLowerCase()} yet`}
          </NativeSelectOption>
          {targets.map((target) => (
            <NativeSelectOption key={target.id} value={target.id}>
              {target.name}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </Field>
    </>
  );
}
