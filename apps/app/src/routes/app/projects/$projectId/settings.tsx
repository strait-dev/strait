import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Shell } from "@setluca/ui/components/shell";
import { createFileRoute } from "@tanstack/react-router";
import DefaultCatchBoundary from "@/components/common/default-catch-boundary";
import NotFound from "@/components/common/not-found";
import { seo } from "@/lib/seo";

export const Route = createFileRoute("/app/projects/$projectId/settings")({
  head: () => ({ meta: seo({ title: "Project settings" }) }),
  errorComponent: DefaultCatchBoundary,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  return (
    <Shell>
      <Card>
        <CardHeader>
          <CardTitle>Project settings</CardTitle>
        </CardHeader>
        <CardContent>
          <p className="text-muted-foreground text-sm">
            No configurable project settings are available at launch.
          </p>
        </CardContent>
      </Card>
    </Shell>
  );
}
