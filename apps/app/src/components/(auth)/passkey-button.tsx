import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { Spinner } from "@setluca/ui/components/spinner";
import { toast } from "@setluca/ui/components/toast";
import { useState } from "react";
import { getPostHog } from "@/lib/analytics";
import { authClient } from "@/lib/auth-client";
import { KeyIcon } from "@/lib/icons";
import { captureSentryAuthError } from "@/lib/sentry";

type PasskeyButtonProps = {
  redirectTo?: string;
  disabled?: boolean;
};

const PasskeyButton = ({ disabled }: PasskeyButtonProps) => {
  const [isLoading, setIsLoading] = useState(false);

  const handlePasskeySignIn = async () => {
    setIsLoading(true);
    try {
      const result = await authClient.signIn.passkey();

      if (!result?.error) {
        getPostHog()?.capture("auth_signed_in", { method: "passkey" });
      }

      if (result?.error) {
        captureSentryAuthError(result.error, {
          operation: "passkey",
          provider: "passkey",
        });
        toast.error(
          String(
            result.error.message ??
              "Unable to sign in with the passkey. Try again."
          )
        );
      }
    } catch (error) {
      captureSentryAuthError(error, {
        operation: "passkey",
        provider: "passkey",
      });
      toast.error("Unable to sign in with the passkey. Try again.");
    }
    setIsLoading(false);
  };

  return (
    <Button
      className="w-full"
      disabled={disabled || isLoading}
      onClick={handlePasskeySignIn}
      variant="outline"
    >
      {isLoading ? (
        <Spinner />
      ) : (
        <HugeiconsIcon className="size-4" icon={KeyIcon} />
      )}
      Sign in with passkey
    </Button>
  );
};

export default PasskeyButton;
