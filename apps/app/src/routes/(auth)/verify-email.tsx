import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { EmptyMedia } from "@setluca/ui/components/empty";
import { createFileRoute, Link, redirect } from "@tanstack/react-router";
import * as z from "zod";
import AuthLayout from "@/components/(auth)/auth-layout";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { CheckCircleIcon, XCircleIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";

const verifyEmailSearchSchema = z.object({
  token: z.string().optional().catch(undefined),
  error: z.string().optional().catch(undefined),
});

const ERROR_MESSAGES: Record<string, string> = {
  INVALID_TOKEN: "Invalid token. Sign in to get a new link.",
  TOKEN_EXPIRED: "This link has expired. Sign in to get a new one.",
};

/**
 * Where a link in a mail ends. A token is handed to the route that the link in
 * a mail opens, which comes back here or leads to the page for a new password.
 */
export const Route = createFileRoute("/(auth)/verify-email")({
  validateSearch: verifyEmailSearchSchema,
  beforeLoad: ({ context, search }) => {
    if (context.isAuthenticated) {
      throw redirect({ to: "/app" });
    }
    if (search.token) {
      const query = new URLSearchParams({
        token: search.token,
        callbackURL: "/verify-email",
      });
      throw redirect({
        href: `/api/auth/verify-email?${query}`,
        reloadDocument: true,
      });
    }
  },
  head: () => ({ meta: seo({ title: "Verify email" }) }),
  errorComponent: ErrorComponent,
  notFoundComponent: NotFound,
  component: VerifyEmailPage,
});

function VerifyEmailPage() {
  const { error } = Route.useSearch();

  return (
    <AuthLayout title="Email verification">
      {error === undefined && (
        <div className="flex flex-col items-center gap-4 py-4 text-center">
          <EmptyMedia media="icon" size="lg" variant="success">
            <HugeiconsIcon className="size-6" icon={CheckCircleIcon} />
          </EmptyMedia>
          <p className="font-medium text-foreground text-sm">
            Email verified successfully
          </p>
          <p className="text-muted-foreground text-sm">
            Your email has been verified. You can now sign in.
          </p>
          <Button render={<Link to="/login" />} variant="brand-solid">
            Sign in
          </Button>
        </div>
      )}

      {error !== undefined && (
        <div className="flex flex-col items-center gap-4 py-4 text-center">
          <EmptyMedia media="icon" size="lg" variant="destructive">
            <HugeiconsIcon className="size-6" icon={XCircleIcon} />
          </EmptyMedia>
          <p className="font-medium text-foreground text-sm">
            Verification failed
          </p>
          <p className="text-muted-foreground text-sm">
            {ERROR_MESSAGES[error] ??
              "The link did not work. Sign in to get a new one."}
          </p>
          <Button render={<Link to="/login" />} variant="brand-solid">
            Back to sign in
          </Button>
        </div>
      )}
    </AuthLayout>
  );
}
