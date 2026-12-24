import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { ChartErrorState } from "@setluca/ui/components/chart-empty-state";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { cn } from "@setluca/ui/utils";
import type { UseQueryResult } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { dimmedWhile } from "@/components/charts/entrance";
import { analyticsProblem } from "@/lib/analytics-problem";

type ChartCardProps<Data> = {
  action?: ReactNode;
  children: (data: Data) => ReactNode;
  className?: string;
  description?: ReactNode;
  /** The height of the content, so that a card keeps its size while it loads and when it is empty. */
  height: number;
  query: UseQueryResult<Data>;
  title: string;
};

/** A card for one question. It says why when it has no answer, so that is never mistaken for a chart with no data. */
export function ChartCard<Data>({
  action,
  children,
  className,
  description,
  height,
  query,
  title,
}: ChartCardProps<Data>) {
  return (
    <Card className={cn("min-w-0", className)}>
      <CardHeader>
        <CardTitle level={2}>{title}</CardTitle>
        {description ? <CardDescription>{description}</CardDescription> : null}
        {action ? <CardAction>{action}</CardAction> : null}
      </CardHeader>
      <CardContent className="flex-1" style={{ minHeight: height }}>
        <ChartAnswer height={height} query={query}>
          {children}
        </ChartAnswer>
      </CardContent>
    </Card>
  );
}

function ChartAnswer<Data>({
  children,
  height,
  query,
}: Pick<ChartCardProps<Data>, "children" | "height" | "query">) {
  // Numbers that are in stay when a later read fails: they are old, not wrong.
  if (query.data !== undefined) {
    return (
      <div
        aria-busy={query.isPlaceholderData}
        className={dimmedWhile(query.isPlaceholderData)}
      >
        {children(query.data)}
      </div>
    );
  }
  if (query.isError) {
    const { title, message } = analyticsProblem(query.error);
    return (
      <ChartErrorState
        message={message}
        onRetry={() => query.refetch()}
        size="sm"
        title={title}
      />
    );
  }
  return <Skeleton aria-hidden="true" className="w-full" style={{ height }} />;
}
