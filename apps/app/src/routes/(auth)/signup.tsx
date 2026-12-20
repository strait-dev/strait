import { createFileRoute, Link, redirect } from "@tanstack/react-router";
import { useEffect } from "react";
import AuthLayout from "@/components/(auth)/auth-layout";
import SignUpForm from "@/components/(auth)/sign-up-form";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { authSearchSchema } from "@/lib/auth-search-schema";
import { seoHead } from "@/lib/seo";
import { storeUtmParams } from "@/lib/utm";

export const Route = createFileRoute("/(auth)/signup")({
  validateSearch: authSearchSchema,
  beforeLoad: ({ context, search }) => {
    if (context.isAuthenticated) {
      throw redirect({ href: search.redirect ?? "/app" });
    }
  },
  head: () =>
    seoHead({
      title: "Sign up",
      description:
        "Create a Strait account to orchestrate jobs, pipelines, and scheduled runs.",
      path: "/signup",
    }),
  errorComponent: ErrorComponent,
  notFoundComponent: NotFound,
  component: SignUpPage,
});

function SignUpPage() {
  const search = Route.useSearch();
  const { redirect: redirectTo } = search;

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
    <AuthLayout title="Create your account">
      <SignUpForm redirectTo={redirectTo} />
      <p className="text-center text-muted-foreground text-sm">
        Already have an account?{" "}
        <Link
          className="text-foreground underline-offset-4 hover:underline"
          to="/login"
        >
          Sign in
        </Link>
      </p>
      <p className="text-pretty text-center text-muted-foreground text-xs">
        By creating an account, you agree to our{" "}
        <a
          className="text-foreground underline-offset-4 hover:underline"
          href="/terms"
          rel="noopener noreferrer"
          target="_blank"
        >
          Terms of Service
        </a>{" "}
        and{" "}
        <a
          className="text-foreground underline-offset-4 hover:underline"
          href="/privacy"
          rel="noopener noreferrer"
          target="_blank"
        >
          Privacy Policy
        </a>
        .
      </p>
    </AuthLayout>
  );
}
