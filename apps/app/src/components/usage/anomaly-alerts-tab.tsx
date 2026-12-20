import { Badge } from "@strait/ui/components/badge";
import { Button } from "@strait/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@strait/ui/components/card";
import { Label } from "@strait/ui/components/label";
import { NoticeBanner } from "@strait/ui/components/notice-banner";
import { NumberInputWithChevrons } from "@strait/ui/components/number-input-with-chevrons";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import {
  type AnomalyAlert,
  anomalyAlertsQueryOptions,
} from "@/hooks/usage/use-anomaly-alerts";
import {
  anomalyConfigQueryOptions,
  useSetAnomalyConfig,
} from "@/hooks/usage/use-anomaly-config";
import { formatMicroUsd } from "@/lib/format";

const SEVERITY_VARIANT: Record<
  string,
  "default" | "secondary" | "destructive"
> = {
  warning: "secondary",
  high: "default",
  critical: "destructive",
};

/** Today's amount against its average, for the amount the alert is about. */
const amounts = (alert: AnomalyAlert) => {
  const [today, average] =
    alert.kind === "reported_cost"
      ? [alert.reported_cost_microusd, alert.avg_7d_reported_cost_microusd]
      : [alert.today_spend, alert.avg_7d_spend];
  return `Today: ${formatMicroUsd(today ?? 0)} vs 7d avg: ${formatMicroUsd(average ?? 0)}`;
};

const AnomalyAlertsTab = () => {
  const { data: alerts } = useQuery(anomalyAlertsQueryOptions());
  const { data: config } = useQuery(anomalyConfigQueryOptions());

  return (
    <div className="space-y-6">
      {/* Anomaly alerts */}
      <Card>
        <CardHeader>
          <CardTitle className="font-medium text-sm">Anomaly alerts</CardTitle>
        </CardHeader>
        <CardContent>
          {!alerts || alerts.length === 0 ? (
            <p className="text-muted-foreground text-sm">
              No anomalies detected. Spending patterns look normal.
            </p>
          ) : (
            <div className="space-y-3">
              {alerts.map((alert) => (
                <Card key={`${alert.organization_id}-${alert.kind}`}>
                  <CardContent className="p-4">
                    <div className="flex items-start justify-between">
                      <div className="space-y-1">
                        <div className="flex items-center gap-2">
                          <Badge
                            variant={
                              SEVERITY_VARIANT[alert.severity] ?? "secondary"
                            }
                          >
                            {alert.severity}
                          </Badge>
                          <span className="text-muted-foreground text-xs">
                            {(alert.spike_ratio ?? 0).toFixed(1)}x spike
                            {alert.kind === "reported_cost"
                              ? " in reported cost"
                              : ""}
                          </span>
                        </div>
                        <p className="text-sm">{amounts(alert)}</p>
                        <p className="text-muted-foreground text-xs">
                          Top contributor: {alert.top_contributor}
                        </p>
                      </div>
                    </div>
                  </CardContent>
                </Card>
              ))}
            </div>
          )}

          <p className="mt-3 text-muted-foreground text-xs">
            Anomaly alerts are automatically sent to your configured
            notification channels (webhooks, Slack, Discord).
          </p>
        </CardContent>
      </Card>

      {/* Configure Thresholds */}
      <ThresholdConfigCard
        criticalThreshold={config?.critical_threshold ?? 10.0}
        warningThreshold={config?.warning_threshold ?? 3.0}
      />
    </div>
  );
};

const ThresholdConfigCard = ({
  warningThreshold,
  criticalThreshold,
}: {
  warningThreshold: number;
  criticalThreshold: number;
}) => (
  <Card>
    <CardHeader>
      <CardTitle className="font-medium text-sm">
        Anomaly detection thresholds
      </CardTitle>
    </CardHeader>
    <CardContent>
      <p className="mb-4 text-muted-foreground text-sm">
        Configure the spike ratio thresholds that trigger anomaly alerts. A
        spike ratio compares today&apos;s spend against the 7-day average.
      </p>
      <ThresholdForm
        criticalThreshold={criticalThreshold}
        key={`${warningThreshold}-${criticalThreshold}`}
        warningThreshold={warningThreshold}
      />
    </CardContent>
  </Card>
);

const ThresholdForm = ({
  warningThreshold,
  criticalThreshold,
}: {
  warningThreshold: number;
  criticalThreshold: number;
}) => {
  const sourceKey = `${warningThreshold}:${criticalThreshold}`;
  const [draft, setDraft] = useState<{
    sourceKey: string | null;
    warning: number;
    critical: number;
  }>({
    sourceKey: null,
    warning: 0,
    critical: 0,
  });
  const mutation = useSetAnomalyConfig();
  const warning =
    draft.sourceKey === sourceKey ? draft.warning : warningThreshold;
  const critical =
    draft.sourceKey === sourceKey ? draft.critical : criticalThreshold;

  const setWarning = (nextWarning: number) => {
    setDraft({
      sourceKey,
      warning: nextWarning,
      critical,
    });
  };

  const setCritical = (nextCritical: number) => {
    setDraft({
      sourceKey,
      warning,
      critical: nextCritical,
    });
  };

  const handleSave = () => {
    if (warning <= 1 || critical <= warning) {
      return;
    }
    mutation.mutate({ warningThreshold: warning, criticalThreshold: critical });
  };

  const isDirty =
    warning !== warningThreshold || critical !== criticalThreshold;

  return (
    <>
      <div className="grid grid-cols-2 gap-4">
        <div className="space-y-2">
          <Label htmlFor="warning-threshold">Warning threshold (x)</Label>
          <NumberInputWithChevrons
            id="warning-threshold"
            min={1.1}
            name="warning-threshold"
            onChange={setWarning}
            step={0.5}
            value={warning}
          />
          <p className="text-muted-foreground text-xs">
            Triggers a warning-level alert (default: 3x)
          </p>
        </div>
        <div className="space-y-2">
          <Label htmlFor="critical-threshold">Critical threshold (x)</Label>
          <NumberInputWithChevrons
            id="critical-threshold"
            min={2}
            name="critical-threshold"
            onChange={setCritical}
            step={1}
            value={critical}
          />
          <p className="text-muted-foreground text-xs">
            Triggers a critical-level alert (default: 10x)
          </p>
        </div>
      </div>
      {isDirty && (
        <div className="mt-4 flex justify-end">
          <Button disabled={mutation.isPending} onClick={handleSave}>
            {mutation.isPending ? "Saving..." : "Save thresholds"}
          </Button>
        </div>
      )}
      {mutation.isSuccess && (
        <NoticeBanner
          className="mt-4"
          title="Thresholds updated"
          variant="success"
        >
          Anomaly detection thresholds are saved.
        </NoticeBanner>
      )}
    </>
  );
};

export default AnomalyAlertsTab;
