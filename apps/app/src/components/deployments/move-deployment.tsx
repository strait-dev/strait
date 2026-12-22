import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@setluca/ui/components/alert-dialog";
import {
  type Deployment,
  type DeploymentMove,
  useMoveDeployment,
} from "@/hooks/api/use-deployments";
import { DEPLOYMENT_MOVES } from "@/lib/deployment-move";

type MoveDeploymentProps = {
  deployment: Deployment | null;
  move: DeploymentMove | undefined;
  onClose: () => void;
};

/** Asks before another deployment becomes the active one of its environment. */
export function MoveDeployment({
  deployment,
  move,
  onClose,
}: MoveDeploymentProps) {
  const moveDeployment = useMoveDeployment();
  const text = DEPLOYMENT_MOVES[move ?? "promote"];
  return (
    <AlertDialog
      onOpenChange={(open) => {
        if (!open) {
          onClose();
        }
      }}
      open={!!(deployment && move)}
    >
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{text.title}</AlertDialogTitle>
          <AlertDialogDescription>
            It becomes the active deployment of {deployment?.environment}.
            {deployment?.manifest_format === "bundle"
              ? " It has a bundle, so the jobs, pipelines and schedules in it are written to this project too."
              : null}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Cancel</AlertDialogCancel>
          <AlertDialogAction
            onClick={() => {
              if (deployment && move) {
                moveDeployment.mutate({
                  id: deployment.id,
                  environment: deployment.environment,
                  move,
                });
              }
              onClose();
            }}
          >
            {text.confirm}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
