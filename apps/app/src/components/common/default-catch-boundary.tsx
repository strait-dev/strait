import { Button } from "@setluca/ui/components/button";
import type { ErrorComponentProps } from "@tanstack/react-router";
import {
  ErrorComponent,
  Link,
  rootRouteId,
  useMatch,
  useRouter,
} from "@tanstack/react-router";
import { useEffect } from "react";
import { captureException } from "@/lib/sentry";

const DefaultCatchBoundary = ({ error }: ErrorComponentProps) => {
  const router = useRouter();
  const isRoot = useMatch({
    strict: false,
    select: (state) => state.id === rootRouteId,
  });

  useEffect(() => {
    captureException(error, {
      tags: {
        location: "catch_boundary",
        is_root: String(isRoot),
      },
    });
  }, [error, isRoot]);

  return (
    <div className="flex min-w-0 flex-1 flex-col items-center justify-center gap-6 p-4">
      <ErrorComponent error={error} />
      <div className="flex flex-wrap items-center gap-2">
        <Button
          onClick={() => router.invalidate()}
          type="button"
          variant="secondary"
        >
          Try Again
        </Button>
        {isRoot ? (
          <Button render={<Link to="/" />} variant="secondary">
            Home
          </Button>
        ) : (
          <Button
            onClick={(e: React.MouseEvent<HTMLButtonElement>) => {
              e.preventDefault();
              window.history.back();
            }}
            type="button"
            variant="secondary"
          >
            Go Back
          </Button>
        )}
      </div>
    </div>
  );
};

export default DefaultCatchBoundary;
