import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import type { ReactNode } from "react";
import type { SearchIcon } from "@/lib/icons";
import { RESOURCE_TABLE_EMPTY_CLASS_NAME } from "./resource-table";

type TableEmptyProps = {
  /** What to do next. */
  children?: ReactNode;
  description: string;
  icon: typeof SearchIcon;
  /** Set while a search or a filter is on, so that the table offers a way back to every row. */
  onClearFilters?: () => void;
  title: string;
};

/** What a table says without rows. */
export function TableEmpty({
  children,
  description,
  icon,
  onClearFilters,
  title,
}: TableEmptyProps) {
  return (
    <Empty border={false} className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg">
          <HugeiconsIcon
            aria-hidden="true"
            className="size-6 text-foreground"
            icon={icon}
          />
        </EmptyMedia>
        <EmptyTitle>{onClearFilters ? "Nothing matches" : title}</EmptyTitle>
        <EmptyDescription>
          {onClearFilters
            ? "No row of this page matches the search and the filters."
            : description}
        </EmptyDescription>
      </EmptyHeader>
      {onClearFilters || children ? (
        <EmptyContent>
          {onClearFilters ? (
            <Button onClick={onClearFilters} variant="outline">
              Clear filters
            </Button>
          ) : (
            children
          )}
        </EmptyContent>
      ) : null}
    </Empty>
  );
}
