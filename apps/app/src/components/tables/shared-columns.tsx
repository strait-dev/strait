import { HugeiconsIcon } from "@hugeicons/react";
import { Button, buttonVariants } from "@setluca/ui/components/button";
import { Checkbox } from "@setluca/ui/components/checkbox";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@setluca/ui/components/dropdown-menu";
import type { RowData } from "@tanstack/react-table";
import type { ReactNode } from "react";
import { Fragment } from "react";
import type { AppColumnDef, AppRow } from "@/hooks/use-app-react-table";
import { MoreVerticalIcon } from "@/lib/icons";

export function createSelectColumn<T extends RowData>(): AppColumnDef<T> {
  return {
    id: "select",
    size: 44,
    maxSize: 44,
    header: ({ table }) => (
      <Checkbox
        aria-label="Select all"
        checked={table.getIsAllPageRowsSelected()}
        indeterminate={
          table.getIsSomePageRowsSelected() && !table.getIsAllPageRowsSelected()
        }
        onCheckedChange={(value) => table.toggleAllPageRowsSelected(!!value)}
      />
    ),
    cell: ({ row }) => (
      // biome-ignore lint/a11y/useKeyWithClickEvents lint/a11y/noNoninteractiveElementInteractions lint/a11y/noStaticElementInteractions: stopPropagation isolates checkbox from row-click delegation
      <div onClick={(e) => e.stopPropagation()}>
        <Checkbox
          aria-label="Select row"
          checked={row.getIsSelected()}
          onCheckedChange={(value) => row.toggleSelected(!!value)}
        />
      </div>
    ),
    enableSorting: false,
    enableHiding: false,
  };
}

type ActionItem<T extends RowData> = {
  label: string;
  icon?: any;
  hidden?: boolean;
  /** Whether the row has the action. Every row has it when left out. */
  isAvailable?: (row: T) => boolean;
  onClick?: (row: AppRow<T>) => void;
  render?: (row: AppRow<T>) => ReactNode;
  variant?: "default" | "destructive";
};

export function createActionsColumn<T extends RowData>(
  actions: ActionItem<T>[]
): AppColumnDef<T> {
  const shownActions = actions.filter((action) => !action.hidden);
  // Room for the menu, for each button with its gap, and for the padding of the cell. The column is pinned, so a
  // button that does not fit lies over the column next to it.
  const buttons = shownActions.filter((action) => !action.render).length;
  const width = 64 + buttons * 36;

  return {
    id: "actions",
    header: "",
    maxSize: width,
    meta: {
      cellClassName:
        "bg-background/95 backdrop-blur supports-[backdrop-filter]:bg-background/80",
      headerClassName:
        "bg-muted/95 backdrop-blur supports-[backdrop-filter]:bg-muted/80",
    },
    size: width,
    cell: ({ row }) => {
      const visibleActions = shownActions.filter(
        (action) => action.isAvailable?.(row.original) ?? true
      );
      return (
        // biome-ignore lint/a11y/useKeyWithClickEvents lint/a11y/noNoninteractiveElementInteractions lint/a11y/noStaticElementInteractions: stopPropagation isolates row actions from row-click delegation
        <div
          className="flex items-center justify-end gap-1"
          data-no-row-click
          onClick={(event) => event.stopPropagation()}
        >
          {visibleActions.flatMap((action) =>
            action.render
              ? []
              : [
                  <button
                    aria-label={action.label}
                    className={buttonVariants({
                      className:
                        action.variant === "destructive"
                          ? "text-destructive-accent"
                          : undefined,
                      size: "icon-sm",
                      variant: "ghost",
                    })}
                    key={action.label}
                    onClick={(event) => {
                      event.stopPropagation();
                      if (
                        action.variant !== "destructive" ||
                        event.detail === 0
                      ) {
                        action.onClick?.(row);
                      }
                    }}
                    onClickCapture={(event) => {
                      event.stopPropagation();
                      if (
                        action.variant !== "destructive" ||
                        event.detail === 0
                      ) {
                        action.onClick?.(row);
                      }
                    }}
                    onMouseDown={(event) => {
                      event.stopPropagation();
                      if (action.variant === "destructive") {
                        window.setTimeout(() => action.onClick?.(row), 50);
                      }
                    }}
                    onMouseUp={(event) => {
                      event.stopPropagation();
                      if (action.variant === "destructive") {
                        window.setTimeout(() => action.onClick?.(row), 0);
                      }
                    }}
                    onPointerDownCapture={(event) => {
                      event.stopPropagation();
                      if (action.variant === "destructive") {
                        window.setTimeout(() => action.onClick?.(row), 50);
                      }
                    }}
                    onPointerUp={(event) => {
                      event.stopPropagation();
                      if (action.variant === "destructive") {
                        window.setTimeout(() => action.onClick?.(row), 0);
                      }
                    }}
                    type="button"
                  >
                    {action.icon ? (
                      <HugeiconsIcon
                        aria-hidden="true"
                        className="size-3.5"
                        icon={action.icon}
                      />
                    ) : (
                      <span className="text-xs">
                        {action.label.slice(0, 1)}
                      </span>
                    )}
                  </button>,
                ]
          )}
          <DropdownMenu>
            <DropdownMenuTrigger
              render={<Button size="icon" variant="ghost" />}
            >
              <span className="sr-only">Row actions</span>
              <HugeiconsIcon
                aria-hidden="true"
                className="size-4"
                icon={MoreVerticalIcon}
              />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              {visibleActions.map((action) => (
                <Fragment key={action.label}>
                  {action.render ? (
                    action.render(row)
                  ) : (
                    <DropdownMenuItem
                      onClick={() => action.onClick?.(row)}
                      variant={action.variant}
                    >
                      {action.icon && (
                        <HugeiconsIcon
                          className="mr-2 size-3.5"
                          icon={action.icon}
                        />
                      )}
                      {action.label}
                    </DropdownMenuItem>
                  )}
                </Fragment>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      );
    },
    enableSorting: false,
    enableHiding: false,
  };
}
