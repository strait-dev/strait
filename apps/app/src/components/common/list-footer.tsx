import { CursorPagination } from "@/components/common/cursor-pagination";
import type { CursorPaginationControls } from "@/hooks/use-cursor-pagination";

type ListFooterProps = {
  /** The page on show. Undefined while it loads. */
  page:
    | { data: unknown[]; has_more: boolean; next_cursor?: string }
    | undefined;
  pagination: CursorPaginationControls;
};

/** The paging under a list that the API gives page by page. */
export function ListFooter({ page, pagination }: ListFooterProps) {
  return (
    <CursorPagination
      cursor={{
        pageSize: pagination.perPage,
        hasMore: page?.has_more ?? false,
        canGoBack: pagination.canGoBack,
        onNext: () => {
          if (page?.next_cursor) {
            pagination.goNext(page.next_cursor);
          }
        },
        onPrev: pagination.goPrev,
        onPageSizeChange: pagination.setPerPage,
      }}
      rowCount={page?.data.length ?? 0}
    />
  );
}
