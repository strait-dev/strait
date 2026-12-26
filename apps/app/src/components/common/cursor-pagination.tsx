import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  Pagination,
  PaginationContent,
  PaginationItem,
} from "@setluca/ui/components/pagination";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@setluca/ui/components/select";
import type { RowData } from "@tanstack/react-table";
import type { AppTable } from "@/hooks/use-app-react-table";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { ChevronLeftIcon, ChevronRightIcon } from "@/lib/icons";

const PAGE_SIZE_OPTIONS = [10, 20, 30, 40, 50] as const;

export type CursorPaginationProps = {
  pageSize: number;
  hasMore: boolean;
  canGoBack: boolean;
  onNext: () => void;
  onPrev: () => void;
  onPageSizeChange: (n: number) => void;
};

/** The rows on the page: of a table, or counted by a list that has none. */
type CursorPaginationPropsWithRows<TData extends RowData> = {
  cursor: CursorPaginationProps;
} & ({ table: AppTable<TData> } | { rowCount: number });

export const CursorPagination = <TData extends RowData>({
  cursor,
  ...rows
}: CursorPaginationPropsWithRows<TData>) => {
  const isHydrated = useIsHydrated();
  const selectedCount =
    "table" in rows ? rows.table.getFilteredSelectedRowModel().rows.length : 0;
  const visibleCount =
    "table" in rows ? rows.table.getRowModel().rows.length : rows.rowCount;
  const pageSize = String(cursor.pageSize);
  // A list that fits on its smallest page has nothing to page through.
  const canPage =
    cursor.canGoBack || cursor.hasMore || visibleCount > PAGE_SIZE_OPTIONS[0];
  // A table has no rows until the browser takes over, which is not the same as an empty one.
  let summary = "";
  if (selectedCount > 0) {
    summary = `${selectedCount} of ${visibleCount} selected`;
  } else if (isHydrated) {
    summary = `${visibleCount} row${visibleCount === 1 ? "" : "s"}`;
  }

  return (
    <div className="flex w-full flex-col gap-2 self-center pt-1 sm:flex-row sm:items-center sm:justify-between">
      <p className="min-h-5 flex-1 text-label text-muted-foreground tabular-nums">
        {summary}
      </p>

      {canPage ? (
        <PageControls
          cursor={cursor}
          isHydrated={isHydrated}
          pageSize={pageSize}
        />
      ) : null}
    </div>
  );
};

function PageControls({
  cursor,
  isHydrated,
  pageSize,
}: {
  cursor: CursorPaginationProps;
  isHydrated: boolean;
  pageSize: string;
}) {
  return (
    <div className="flex items-center justify-between gap-4">
      <div className="flex items-center gap-2">
        <span className="text-label text-muted-foreground" id="page-size">
          Rows per page
        </span>
        <Select
          onValueChange={(value) => {
            if (!value) {
              return;
            }
            cursor.onPageSizeChange(Number(value));
          }}
          value={pageSize}
        >
          <SelectTrigger aria-labelledby="page-size" className="w-16" size="sm">
            <SelectValue placeholder={pageSize} />
          </SelectTrigger>
          <SelectContent side="top">
            {PAGE_SIZE_OPTIONS.map((size) => (
              <SelectItem key={size} value={`${size}`}>
                {size}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>

      <Pagination className="w-auto" size="default">
        <PaginationContent>
          <PaginationItem>
            <Button
              aria-label="Go to previous page"
              disabled={!(isHydrated && cursor.canGoBack)}
              onClick={cursor.onPrev}
              size="icon-sm"
              variant="outline"
            >
              <HugeiconsIcon
                aria-hidden="true"
                className="size-4"
                icon={ChevronLeftIcon}
              />
            </Button>
          </PaginationItem>
          <PaginationItem>
            <Button
              aria-label="Go to next page"
              disabled={!(isHydrated && cursor.hasMore)}
              onClick={cursor.onNext}
              size="icon-sm"
              variant="outline"
            >
              <HugeiconsIcon
                aria-hidden="true"
                className="size-4"
                icon={ChevronRightIcon}
              />
            </Button>
          </PaginationItem>
        </PaginationContent>
      </Pagination>
    </div>
  );
}
