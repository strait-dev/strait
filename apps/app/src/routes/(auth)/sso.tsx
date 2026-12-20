import { createFileRoute, Link, redirect } from "@tanstack/react-router";
import AuthLayout from "@/components/(auth)/auth-layout";
import SsoForm from "@/components/(auth)/sso-form";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { authSearchSchema } from "@/lib/auth-search-schema";
import { seo } from "@/lib/seo";

export const Route = createFileRoute("/(auth)/sso")({
  validateSearch: authSearchSchema,
  beforeLoad: ({ context, search }) => {
    if (context.isAuthenticated) {
      throw redirect({ href: search.redirect ?? "/app" });
    }
  },
  head: () => ({ meta: seo({ title: "SSO" }) }),
  errorComponent: ErrorComponent,
  notFoundComponent: NotFound,
  component: SsoPage,
});

function SsoPage() {
  const { redirect: redirectTo } = Route.useSearch();

  return (
    <AuthLayout title="SSO roadmap">
      <SsoForm redirectTo={redirectTo} />
      <p className="text-center text-muted-foreground text-sm">
        <Link
          className="text-foreground underline-offset-4 hover:underline"
          to="/login"
        >
          Back to sign in
        </Link>
      </p>
    </AuthLayout>
  );
}
