import { StatusBadge } from "@setluca/ui/components/status-badge";
import type { Environment } from "@/hooks/api/use-environments";

/** The jobs of an archived environment are paused. */
export function EnvironmentStatus({
  environment,
}: {
  environment: Pick<Environment, "archived_at">;
}) {
  return environment.archived_at ? (
    <StatusBadge label="Archived" status="disabled" />
  ) : (
    <StatusBadge label="In use" status="enabled" />
  );
}
