import { HugeiconsIcon } from "@hugeicons/react";
import { EmptyMedia } from "@setluca/ui/components/empty";
import { Kbd } from "@setluca/ui/components/kbd";
import { createFileRoute, redirect } from "@tanstack/react-router";
import { createServerFn } from "@tanstack/react-start";
import { useState } from "react";
import { z } from "zod";
import AuthLayout from "@/components/(auth)/auth-layout";
import CliSignInRequest from "@/components/(auth)/cli-sign-in-request";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { apiRequest } from "@/lib/api-client.server";
import {
  readCliSignInTarget,
  requireShownProject,
} from "@/lib/cli-sign-in.server";
import { CheckCircleIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import { authMiddleware } from "@/middlewares/auth";

const deviceSearchSchema = z.object({
  code: z.string().optional().catch(undefined),
});

const fetchTarget = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(({ context }) => readCliSignInTarget(context));

const approveDeviceCode = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    z.object({ projectId: z.string().min(1), userCode: z.string().min(1) })
  )
  .handler(async ({ context, data }) => {
    const projectId = await requireShownProject(context, data.projectId);
    return await apiRequest("POST", "/v2/device-codes/approve", {
      projectId,
      body: {
        project_id: projectId,
        user_code: data.userCode,
      },
    });
  });

export const Route = createFileRoute("/(auth)/device")({
  validateSearch: deviceSearchSchema,
  beforeLoad: ({ context, search }) => {
    if (!context.isAuthenticated) {
      throw redirect({
        to: "/login",
        search: {
          redirect: search.code
            ? `/device?code=${encodeURIComponent(search.code)}`
            : "/device",
        },
      });
    }
  },
  loader: () => fetchTarget(),
  head: () => ({ meta: seo({ title: "Device authorization" }) }),
  errorComponent: ErrorComponent,
  notFoundComponent: NotFound,
  component: DeviceAuthPage,
});

function DeviceAuthPage() {
  const { code } = Route.useSearch();
  const target = Route.useLoaderData();
  const [status, setStatus] = useState<
    "idle" | "approving" | "approved" | "error"
  >("idle");
  const [error, setError] = useState<string | null>(null);

  if (!code) {
    return (
      <AuthLayout
        description="Enter the code shown in your terminal to authorize the CLI."
        title="Device authorization"
      >
        <p className="text-center text-muted-foreground text-sm">
          No authorization code provided. Run <Kbd>strait login</Kbd> in your
          terminal to get started.
        </p>
      </AuthLayout>
    );
  }

  if (!target) {
    return (
      <AuthLayout
        description="The CLI gets a key to one project, and you have none open."
        title="Open a project first"
      >
        <p className="text-center text-muted-foreground text-sm">
          Open the project in the dashboard, then load this page again.
        </p>
      </AuthLayout>
    );
  }

  async function handleApprove(projectId: string, userCode: string) {
    setStatus("approving");
    setError(null);

    try {
      await approveDeviceCode({ data: { projectId, userCode } });
      setStatus("approved");
    } catch (err) {
      setStatus("error");
      setError(
        err instanceof Error ? err.message : "Failed to authorize device"
      );
    }
  }

  if (status === "approved") {
    return (
      <AuthLayout
        description="You can close this window and return to your terminal."
        title="Device authorized"
      >
        <div className="flex flex-col items-center gap-3">
          <EmptyMedia media="icon" size="lg" variant="success">
            <HugeiconsIcon className="size-6" icon={CheckCircleIcon} />
          </EmptyMedia>
          <p className="text-center text-muted-foreground text-sm">
            The Strait CLI has been authorized successfully.
            <br />
            You can close this tab and return to your terminal.
          </p>
        </div>
      </AuthLayout>
    );
  }

  return (
    <CliSignInRequest
      approving={status === "approving"}
      code={code}
      error={error}
      onApprove={() => handleApprove(target.projectId, code)}
      onDeny={() => window.close()}
      organizationName={target.organizationName}
      projectName={target.projectName}
    />
  );
}
