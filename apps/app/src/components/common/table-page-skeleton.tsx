import { Shell } from "@setluca/ui/components/shell";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { useRouterState } from "@tanstack/react-router";
import { PageHeading } from "./page-heading";
import { navGroups } from "./sidebar-commands";

const ROW_WIDTHS = [
  "w-40",
  "w-28",
  "w-48",
  "w-32",
  "w-44",
  "w-36",
  "w-28",
  "w-40",
];

/** Stands for a list page. The name of the page is known before its rows, so only the rows are left to load. */
const TablePageSkeleton = () => {
  const pathname = useRouterState({ select: (s) => s.location.pathname });
  const title = navGroups
    .flatMap(({ items }) => items)
    .find(({ url }) => pathname.startsWith(url))?.title;

  return (
    <Shell aria-busy="true" data-page-skeleton="">
      <PageHeading
        description={<Skeleton className="my-1 h-3.5 w-72 max-w-full" />}
        title={title ?? <Skeleton className="h-7 w-40" />}
      />
      <Skeleton className="h-9 w-64 max-w-full" />
      <div className="overflow-hidden rounded-lg border">
        <div className="flex h-10 items-center border-b bg-muted/50 px-3">
          <Skeleton className="h-3 w-20" />
        </div>
        {ROW_WIDTHS.map((width, index) => (
          <div
            className="flex h-12 items-center gap-6 border-b px-3 last:border-b-0"
            // biome-ignore lint/suspicious/noArrayIndexKey: the rows never change
            key={index}
          >
            <Skeleton className={`h-3.5 ${width}`} />
            <Skeleton className="hidden h-3.5 w-20 sm:block" />
            <Skeleton className="ml-auto h-3.5 w-16" />
          </div>
        ))}
      </div>
    </Shell>
  );
};

export default TablePageSkeleton;
