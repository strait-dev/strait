import { HugeiconsIcon } from "@hugeicons/react";
import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import { Frame, FramePanel } from "@setluca/ui/components/frame";
import { Spinner } from "@setluca/ui/components/spinner";
import AuthLayout from "@/components/(auth)/auth-layout";
import PermissionGroups from "@/components/(auth)/permission-groups";
import { LinkSquareIcon } from "@/lib/icons";
import type { ConsentRequest as Request } from "@/lib/oauth-consent.server";

export type ConsentStatus = "idle" | "authorizing" | "denying";

/** What an app asks for, where the answer goes, and the two answers. */
const ConsentRequest = ({
  request,
  status,
  error,
  onAnswer,
}: {
  request: Request;
  status: ConsentStatus;
  error: string | null;
  onAnswer: (accept: boolean) => void;
}) => (
  <AuthLayout
    description={`"${request.clientName}" wants access to your Strait account`}
    title="Authorize application"
  >
    <div className="flex flex-col gap-4">
      <Frame stacked>
        <FramePanel>
          <p className="mb-3 font-medium text-foreground text-sm">
            Permissions requested
          </p>
          <PermissionGroups permissions={request.scopes} />
        </FramePanel>
        <FramePanel>
          <p className="text-muted-foreground text-xs">
            This app will{" "}
            <span className="font-medium text-foreground">not</span> be able to
            manage API keys or change account settings.
          </p>
        </FramePanel>
      </Frame>

      <Alert>
        <HugeiconsIcon
          className="size-3.5 shrink-0 text-muted-foreground"
          icon={LinkSquareIcon}
        />
        <AlertDescription>
          <span>
            Access goes to{" "}
            <span className="break-all font-medium text-foreground">
              {request.redirectHost}
            </span>
          </span>
          <span>
            The app chose its own name. Authorize it only if you know this
            address.
          </span>
        </AlertDescription>
      </Alert>

      {error ? (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      ) : null}

      <div className="flex w-full gap-3">
        <Button
          className="flex-1"
          disabled={status !== "idle"}
          onClick={() => onAnswer(false)}
          type="button"
          variant="secondary-outline"
        >
          {status === "denying" ? "Denying..." : "Deny"}
        </Button>
        <Button
          className="flex-1"
          disabled={status !== "idle"}
          onClick={() => onAnswer(true)}
          type="button"
          variant="brand-solid"
        >
          {status === "authorizing" ? (
            <>
              <Spinner />
              Authorizing...
            </>
          ) : (
            "Authorize"
          )}
        </Button>
      </div>

      <p className="text-center text-muted-foreground text-xs">
        You can revoke access at any time in Settings.
      </p>
    </div>
  </AuthLayout>
);

export default ConsentRequest;
