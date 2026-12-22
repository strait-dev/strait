import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@setluca/ui/components/alert";
import type { AuditCheck } from "@/hooks/api/use-audit-log";

/** What the check of the whole log found. */
export function AuditCheckResult({ check }: { check: AuditCheck }) {
  const checked = check.events_checked.toLocaleString();
  return check.valid ? (
    <Alert role="status">
      <AlertTitle>The log is intact</AlertTitle>
      <AlertDescription>
        {checked} entries checked. None was changed or taken out.
      </AlertDescription>
    </Alert>
  ) : (
    <Alert variant="destructive">
      <AlertTitle>The log does not add up</AlertTitle>
      <AlertDescription>
        {check.broken_at_id
          ? `Entry ${check.broken_at_id} was changed, or one before it was taken out.`
          : "An entry was changed or taken out."}{" "}
        {checked} entries checked. Tell whoever runs your Strait.
      </AlertDescription>
    </Alert>
  );
}
