import { Shell } from "@setluca/ui/components/shell";
import { createFileRoute } from "@tanstack/react-router";
import { GettingStarted } from "@/components/common/getting-started";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/")({
  loader: ({ context }) => {
    const { session } = context as AppRouteContext;

    return { session };
  },
  head: () => ({ meta: seo({ title: "Getting started" }) }),
  component: RouteComponent,
});

function RouteComponent() {
  const { session } = Route.useLoaderData();

  return (
    <Shell>
      <GettingStarted user={session.user} />
    </Shell>
  );
}
