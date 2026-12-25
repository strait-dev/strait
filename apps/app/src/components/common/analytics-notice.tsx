import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { Card, CardContent } from "@setluca/ui/components/card";
import {
  analyticsProblem,
  isAnalyticsNotConfigured,
} from "@/lib/analytics-problem";
import { TrendingUpIcon } from "@/lib/icons";

/** Says why analytics have no answer, in place of the charts that would show it. */
const AnalyticsNotice = ({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry: () => void;
}) => {
  const { title, message } = analyticsProblem(error);
  return (
    <Card role="status">
      <CardContent className="flex flex-col gap-4 sm:flex-row sm:items-center">
        <span
          aria-hidden="true"
          className="flex size-10 shrink-0 items-center justify-center rounded-lg bg-muted text-muted-foreground"
        >
          <HugeiconsIcon icon={TrendingUpIcon} size={20} />
        </span>
        <div className="grid min-w-0 flex-1 gap-0.5">
          <h2 className="text-title">{title}</h2>
          <p className="max-w-prose text-muted-foreground text-sm">{message}</p>
        </div>
        {isAnalyticsNotConfigured(error) ? null : (
          <Button className="self-start" onClick={onRetry} variant="outline">
            Retry
          </Button>
        )}
      </CardContent>
    </Card>
  );
};

export default AnalyticsNotice;
