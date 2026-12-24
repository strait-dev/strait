import { HugeiconsIcon } from "@hugeicons/react";
import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import { AlertIcon } from "@/lib/icons";

type InlineErrorProps = {
  message?: string;
  onRetry?: () => void;
};

const InlineError = ({
  message = "Unable to load this. Try again.",
  onRetry,
}: InlineErrorProps) => (
  <Alert variant="destructive">
    <HugeiconsIcon className="size-4" icon={AlertIcon} />
    <AlertDescription className="flex items-center justify-between gap-3">
      <span className="min-w-0">{message}</span>
      {onRetry && (
        <Button
          className="shrink-0"
          onClick={onRetry}
          size="sm"
          variant="outline"
        >
          Retry
        </Button>
      )}
    </AlertDescription>
  </Alert>
);

export default InlineError;
