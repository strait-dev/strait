import { Button } from "@strait/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@strait/ui/components/card";
import {
  analyticsProblem,
  isAnalyticsNotConfigured,
} from "@/lib/analytics-problem";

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
      <CardHeader>
        <CardTitle className="font-medium text-sm">{title}</CardTitle>
      </CardHeader>
      <CardContent className="flex flex-col items-start gap-3">
        <p className="max-w-prose text-muted-foreground text-sm">{message}</p>
        {!isAnalyticsNotConfigured(error) && (
          <Button onClick={onRetry} variant="outline">
            Retry
          </Button>
        )}
      </CardContent>
    </Card>
  );
};

export default AnalyticsNotice;
