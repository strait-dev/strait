import type { Deployment, DeploymentMove } from "@/hooks/api/use-deployments";

/** What the buttons and the question say for each way to make a deployment active. */
export const DEPLOYMENT_MOVES = {
  promote: {
    label: "Promote",
    title: "Promote this deployment?",
    confirm: "Promote",
  },
  rollback: {
    label: "Roll back",
    title: "Roll back to this deployment?",
    confirm: "Roll back",
  },
} as const satisfies Record<
  DeploymentMove,
  { label: string; title: string; confirm: string }
>;

/**
 * How a deployment can become the active one of its environment: a rollback when it is older than the active one,
 * and a promote otherwise. Undefined for the active one and for a draft, which the server refuses.
 */
export function deploymentMove(
  deployment: Pick<Deployment, "created_at" | "environment" | "status">,
  shown: readonly Pick<Deployment, "created_at" | "environment" | "status">[]
): DeploymentMove | undefined {
  if (deployment.status !== "finalized") {
    return;
  }
  const active = shown.find(
    ({ environment, status }) =>
      status === "promoted" && environment === deployment.environment
  );
  return active && new Date(deployment.created_at) < new Date(active.created_at)
    ? "rollback"
    : "promote";
}
