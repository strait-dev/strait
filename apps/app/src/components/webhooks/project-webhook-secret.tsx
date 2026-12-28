import { useQuery } from "@tanstack/react-query";
import { SigningSecretCard } from "@/components/common/signing-secret-card";
import {
  projectWebhookSecretQueryOptions,
  useRotateProjectWebhookSecret,
} from "@/hooks/api/use-webhooks";

/** The secret that signs the webhooks of jobs and of waits in this project. */
export function ProjectWebhookSecret({ canRotate }: { canRotate: boolean }) {
  const secret = useQuery({
    ...projectWebhookSecretQueryOptions(),
    throwOnError: false,
  });
  const rotate = useRotateProjectWebhookSecret();
  return (
    <SigningSecretCard
      canChange={canRotate}
      description="Signs the webhooks of your jobs and of runs that wait for an event. A subscription has a secret of its own."
      name="webhook secret"
      none="This project has no secret yet, so these webhooks are not signed."
      rotate={rotate}
      secret={secret}
      signed="each webhook"
      title="Webhook secret of the project"
    />
  );
}
