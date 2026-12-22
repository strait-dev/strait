import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Badge } from "@setluca/ui/components/badge";
import { Button } from "@setluca/ui/components/button";
import { Card, CardContent } from "@setluca/ui/components/card";
import { CodeBlock } from "@setluca/ui/components/code-block";
import { StatusBadge } from "@setluca/ui/components/status-badge";

import { RunLink } from "@/components/runs/run-target";
import type { Wait } from "@/hooks/api/types";

const WaitDetail = ({
  wait,
  onClose,
}: {
  wait: Wait | null;
  onClose: () => void;
}) => {
  if (!wait) {
    return null;
  }

  const runId = wait.job_run_id ?? wait.pipeline_run_id;
  return (
    <Card>
      <CardContent className="space-y-3">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <StatusBadge status={wait.status} />
            <span className="text-muted-foreground text-xs">
              {new Date(wait.requested_at).toLocaleString()}
            </span>
          </div>
          <Button onClick={onClose} variant="ghost">
            Close
          </Button>
        </div>
        <p className="mb-2 font-mono text-sm">{wait.event_key}</p>
        <div className="flex items-center gap-4 text-muted-foreground text-xs">
          <span>
            Source:{" "}
            <Badge className="font-mono" variant="secondary-light">
              {wait.source_type}
            </Badge>
          </span>
          <span>
            Type:{" "}
            <Badge className="font-mono" variant="secondary-light">
              {wait.trigger_type}
            </Badge>
          </span>
          {runId ? (
            <span>
              Run: <RunLink id={runId} />
            </span>
          ) : null}
        </div>
        {wait.request_payload != null && (
          <CodeBlock
            code={JSON.stringify(wait.request_payload, null, 2)}
            language="json"
            maxHeight={300}
          />
        )}
        {wait.error && (
          <Alert variant="destructive">
            <AlertDescription>{wait.error}</AlertDescription>
          </Alert>
        )}
      </CardContent>
    </Card>
  );
};

export default WaitDetail;
