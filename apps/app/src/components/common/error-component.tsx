import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import { useQueryErrorResetBoundary } from "@tanstack/react-query";
import { Link, useRouter } from "@tanstack/react-router";
import { useEffect } from "react";
import { apiErrorStatus, apiFailureHint } from "@/lib/api-error-status";
import { AlertIcon } from "@/lib/icons";
import { captureException } from "@/lib/sentry";

const explain = (error: unknown): { title: string; description: string } => {
  if (apiErrorStatus(error) === 403) {
    return {
      title: "You cannot open this page",
      description:
        "Your role in this project does not include it. Ask an admin of the project for access.",
    };
  }
  return {
    title: "Unable to load this page",
    description:
      apiFailureHint(error) ?? "Check your connection, then try again.",
  };
};

const ErrorComponent = ({ error }: { error: unknown }) => {
  const router = useRouter();
  const queryClientErrorBoundary = useQueryErrorResetBoundary();

  const isDev = process.env.NODE_ENV !== "production";
  const normalized = error instanceof Error ? error : new Error(String(error));
  const { title, description } = explain(error);

  useEffect(() => {
    queryClientErrorBoundary.reset();
  }, [queryClientErrorBoundary]);

  useEffect(() => {
    captureException(error, {
      tags: {
        location: "error_boundary",
        error_type: normalized.name,
      },
    });
  }, [error, normalized.name]);

  return (
    <Empty border={false} className="min-h-[60dvh]" role="alert">
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg" variant="destructive">
          <HugeiconsIcon aria-hidden="true" icon={AlertIcon} />
        </EmptyMedia>
        <EmptyTitle className="type-section">{title}</EmptyTitle>
        <EmptyDescription>{description}</EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <div className="flex gap-2">
          <Button onClick={() => router.invalidate()}>Try again</Button>
          <Button render={<Link to="/" />} variant="outline">
            Go home
          </Button>
        </div>
      </EmptyContent>
      {isDev ? (
        <details className="w-full max-w-2xl text-start">
          <summary className="cursor-pointer text-center text-label text-muted-foreground">
            Error details (development only)
          </summary>
          <CodeBlock
            className="mt-3"
            code={normalized.stack ?? normalized.message}
            maxHeight={320}
            wrap
          />
        </details>
      ) : null}
    </Empty>
  );
};

export default ErrorComponent;
