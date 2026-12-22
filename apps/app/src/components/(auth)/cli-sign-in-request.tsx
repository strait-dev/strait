import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import { Frame, FramePanel } from "@setluca/ui/components/frame";
import { Kbd } from "@setluca/ui/components/kbd";
import { Spinner } from "@setluca/ui/components/spinner";
import AuthLayout from "@/components/(auth)/auth-layout";
import PermissionGroups from "@/components/(auth)/permission-groups";
import {
  CLI_KEY_LIFETIME_DAYS,
  CLI_KEY_PERMISSIONS,
} from "@/lib/cli-key-permissions";

/** The code of the terminal, the project that the key is for, and what the key may do. */
const CliSignInRequest = ({
  code,
  projectName,
  organizationName,
  approving,
  error,
  onApprove,
  onDeny,
}: {
  code: string;
  projectName: string;
  organizationName: string;
  approving: boolean;
  error: string | null;
  onApprove: () => void;
  onDeny: () => void;
}) => (
  <AuthLayout
    description="A device asks for an API key to one of your projects."
    title="Authorize CLI"
  >
    <div className="flex flex-col gap-4">
      <div className="flex flex-col items-center gap-1">
        <p className="text-muted-foreground text-sm">
          Confirm this code matches your terminal:
        </p>
        <Kbd className="px-6 py-3 font-bold text-2xl" size="lg">
          {code}
        </Kbd>
      </div>

      <Frame stacked>
        <FramePanel>
          <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-sm">
            <dt className="text-muted-foreground">Project</dt>
            <dd className="min-w-0 break-words font-medium text-foreground">
              {projectName}
            </dd>
            <dt className="text-muted-foreground">Organization</dt>
            <dd className="min-w-0 break-words font-medium text-foreground">
              {organizationName}
            </dd>
          </dl>
        </FramePanel>
        <FramePanel>
          <p className="mb-3 font-medium text-foreground text-sm">
            What the key may do
          </p>
          <PermissionGroups compact permissions={CLI_KEY_PERMISSIONS} />
        </FramePanel>
        <FramePanel>
          <p className="text-muted-foreground text-xs">
            The key works in every environment of this project. It expires in{" "}
            {CLI_KEY_LIFETIME_DAYS} days, or sooner when the project sets a
            shorter limit. You can revoke it under API keys.
          </p>
        </FramePanel>
      </Frame>

      {error ? (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      ) : null}

      <div className="flex w-full gap-3">
        <Button
          className="flex-1"
          onClick={onDeny}
          type="button"
          variant="secondary-outline"
        >
          Deny
        </Button>
        <Button
          className="flex-1"
          disabled={approving}
          onClick={onApprove}
          type="button"
          variant="brand-solid"
        >
          {approving ? (
            <>
              <Spinner />
              Authorizing...
            </>
          ) : (
            "Authorize"
          )}
        </Button>
      </div>
    </div>
  </AuthLayout>
);

export default CliSignInRequest;
