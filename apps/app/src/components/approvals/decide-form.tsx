import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  FieldLegend,
  FieldSet,
} from "@setluca/ui/components/field";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { RadioCard, RadioGroup } from "@setluca/ui/components/radio-group";
import { Spinner } from "@setluca/ui/components/spinner";
import { Textarea } from "@setluca/ui/components/textarea";
import { useId, useState } from "react";
import type { Approval, ApprovalAnswer } from "@/hooks/api/types";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { reasonLabel } from "@/lib/approvals";

type Verdict = ApprovalAnswer["verdict"];

type DecideFormProps = {
  approval: Approval;
  /** Why the last answer was not saved. */
  error?: string;
  isPending: boolean;
  onAnswer: (answer: ApprovalAnswer) => void;
};

/**
 * The answer to an approval: a verdict, a reason and an optional note. The button
 * names the verdict, so nobody approves with a key press they meant for a reason.
 */
const DecideForm = ({
  approval,
  error,
  isPending,
  onAnswer,
}: DecideFormProps) => {
  const id = useId();
  const isHydrated = useIsHydrated();
  const [verdict, setVerdict] = useState<Verdict>();
  const [reason, setReason] = useState("");
  const [note, setNote] = useState("");
  const [missing, setMissing] = useState<"verdict" | "reason">();

  const reasons = verdict ? (approval.reason_codes[verdict] ?? []) : [];

  const submit = () => {
    if (!verdict) {
      setMissing("verdict");
      return;
    }
    if (!reason) {
      setMissing("reason");
      document.getElementById(`${id}-reason`)?.focus();
      return;
    }
    setMissing(undefined);
    onAnswer({ verdict, reason_code: reason, note: note.trim() || undefined });
  };

  return (
    <form
      className="flex flex-col gap-5"
      noValidate
      onSubmit={(event) => {
        event.preventDefault();
        submit();
      }}
    >
      <FieldSet disabled={!isHydrated || isPending}>
        <FieldLegend id={`${id}-verdict`} variant="label">
          Your answer
        </FieldLegend>
        <RadioGroup
          aria-describedby={approval.can_approve ? undefined : `${id}-own`}
          aria-invalid={missing === "verdict"}
          aria-labelledby={`${id}-verdict`}
          className="sm:grid-cols-2"
          disabled={!isHydrated || isPending}
          onValueChange={(value) => {
            setVerdict(value as Verdict);
            // The reasons of the two answers differ.
            setReason("");
            setMissing(undefined);
          }}
          value={verdict ?? null}
        >
          <RadioCard
            className="has-data-checked:bg-muted/50"
            description="Lets the run go on."
            disabled={!approval.can_approve}
            id={`${id}-approve`}
            label="Approve"
            value="approve"
          />
          <RadioCard
            className="has-data-checked:bg-muted/50"
            description="Tells the run not to do it."
            disabled={!approval.can_reject}
            id={`${id}-reject`}
            label="Reject"
            value="reject"
          />
        </RadioGroup>
        {approval.can_approve ? null : (
          <FieldDescription id={`${id}-own`}>
            You asked for this, or the run acts for you. Somebody else has to
            approve it. You can still reject it.
          </FieldDescription>
        )}
        {missing === "verdict" ? (
          <FieldError>Choose approve or reject.</FieldError>
        ) : null}
      </FieldSet>

      <Field>
        <FieldLabel htmlFor={`${id}-reason`}>Reason</FieldLabel>
        <NativeSelect
          aria-describedby={
            missing === "reason" ? `${id}-reason-error` : undefined
          }
          aria-invalid={missing === "reason"}
          className="w-full"
          disabled={!(isHydrated && verdict) || isPending}
          id={`${id}-reason`}
          onChange={(event) => {
            setReason(event.target.value);
            setMissing(undefined);
          }}
          required
          value={reason}
        >
          <NativeSelectOption value="">
            {verdict ? "Choose a reason" : "Choose an answer first"}
          </NativeSelectOption>
          {reasons.map((code) => (
            <NativeSelectOption key={code} value={code}>
              {reasonLabel(code)}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        {missing === "reason" ? (
          <FieldError id={`${id}-reason-error`}>Choose a reason.</FieldError>
        ) : null}
      </Field>

      <Field>
        <FieldLabel htmlFor={`${id}-note`}>Note (optional)</FieldLabel>
        <Textarea
          aria-describedby={`${id}-note-help`}
          disabled={!isHydrated || isPending}
          id={`${id}-note`}
          maxLength={2000}
          onChange={(event) => setNote(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
              event.preventDefault();
              event.currentTarget.form?.requestSubmit();
            }
          }}
          rows={3}
          value={note}
        />
        <FieldDescription id={`${id}-note-help`}>
          Everybody who can see this approval can read the note.
        </FieldDescription>
      </Field>

      {error ? (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      ) : null}

      <Button
        className="w-full sm:w-auto sm:self-start"
        disabled={!isHydrated || isPending}
        type="submit"
        variant={verdict === "reject" ? "destructive" : "brand-solid"}
      >
        {isPending ? <Spinner aria-hidden="true" /> : null}
        {submitLabel(verdict, isPending)}
      </Button>
    </form>
  );
};

const submitLabel = (verdict: Verdict | undefined, isPending: boolean) => {
  if (isPending) {
    return "Sending…";
  }
  if (!verdict) {
    return "Send answer";
  }
  return verdict === "approve" ? "Approve" : "Reject";
};

export default DecideForm;
