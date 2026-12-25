import { HugeiconsIcon } from "@hugeicons/react";
import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import { createFileRoute, Link, redirect } from "@tanstack/react-router";
import { createServerFn } from "@tanstack/react-start";
import { useEffect } from "react";
import AuthDivider from "@/components/(auth)/auth-divider";
import AuthLayout from "@/components/(auth)/auth-layout";
import OneTapInitializer from "@/components/(auth)/one-tap-initializer";
import PasskeyButton from "@/components/(auth)/passkey-button";
import SignInForm from "@/components/(auth)/sign-in-form";
import SocialProviders from "@/components/(auth)/social-providers";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { authSearchSchema } from "@/lib/auth-search-schema";
import { MailIcon } from "@/lib/icons";
import { seoHead } from "@/lib/seo";
import { storeUtmParams } from "@/lib/utm";

const OAUTH_ERROR_MESSAGES: Record<string, string> = {
  OAuthSignin: "Unable to start signing in. Try again.",
  OAuthCallback: "Unable to finish signing in. Try again.",
  OAuthCreateAccount:
    "Unable to create your account. This email may already have an account. Try signing in.",
  OAuthAccountNotLinked:
    "This email already signs in another way. Use the way you signed in before.",
  account_not_linked:
    "This email already signs in another way. Use the way you signed in before.",
  email_not_verified:
    "This email is not verified. Verify it with your provider, or use the link in our email, and sign in again.",
  AccessDenied: "The sign-in was canceled. Try again, or use another way.",
  Verification:
    "This link has expired or was used before. Sign in to get a new one.",
};

function formatOAuthError(error: string): string {
  return OAUTH_ERROR_MESSAGES[error] ?? error;
}

const getSocialProviderAvailability = createServerFn({ method: "GET" }).handler(
  () => ({
    google: !!(
      process.env.GOOGLE_CLIENT_ID && process.env.GOOGLE_CLIENT_SECRET
    ),
    github: !!(
      process.env.GITHUB_CLIENT_ID && process.env.GITHUB_CLIENT_SECRET
    ),
  })
);

export const Route = createFileRoute("/(auth)/login")({
  validateSearch: authSearchSchema,
  beforeLoad: ({ context, search }) => {
    if (context.isAuthenticated) {
      throw redirect({ href: search.redirect ?? "/app" });
    }
  },
  loader: () => getSocialProviderAvailability(),
  head: () =>
    seoHead({
      title: "Sign in",
      description:
        "Sign in to your Strait account to manage jobs, pipelines, and runs.",
      path: "/login",
    }),
  errorComponent: ErrorComponent,
  notFoundComponent: NotFound,
  component: LoginPage,
});

function LoginPage() {
  const search = Route.useSearch();
  const providers = Route.useLoaderData();
  const { redirect: redirectTo, error: searchError } = search;

  useEffect(() => {
    storeUtmParams({
      utm_source: search.utm_source,
      utm_medium: search.utm_medium,
      utm_campaign: search.utm_campaign,
      utm_term: search.utm_term,
      utm_content: search.utm_content,
      ref: search.ref,
    });
  }, [search]);

  return (
    <AuthLayout title="Sign in to Strait">
      {searchError ? (
        <Alert variant="destructive">
          <AlertDescription>{formatOAuthError(searchError)}</AlertDescription>
        </Alert>
      ) : null}

      <SignInForm
        onTwoFactorRequired={() => {
          window.location.href = `/two-factor${redirectTo ? `?redirect=${encodeURIComponent(redirectTo)}` : ""}`;
        }}
        redirectTo={redirectTo}
      />
      {providers.google || providers.github ? (
        <>
          <AuthDivider />
          <SocialProviders providers={providers} redirectTo={redirectTo} />
        </>
      ) : null}
      <AuthDivider />
      <PasskeyButton />
      <Button
        className="w-full"
        render={<Link search={{ redirect: redirectTo }} to="/magic-link" />}
        variant="outline"
      >
        <HugeiconsIcon className="size-4" icon={MailIcon} />
        Sign in with magic link
      </Button>
      <p className="text-center text-muted-foreground text-sm">
        Don't have an account?{" "}
        <Link
          className="text-foreground underline-offset-4 hover:underline"
          to="/signup"
        >
          Sign up
        </Link>
      </p>

      <OneTapInitializer />
    </AuthLayout>
  );
}
