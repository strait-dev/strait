import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { Checkbox } from "@setluca/ui/components/checkbox";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@setluca/ui/components/dropdown-menu";
import type { RowData } from "@tanstack/react-table";
import type {
  AppCellContext,
  AppColumnDef,
  AppRow,
} from "@/hooks/use-app-react-table";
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
  icon: typeof MoreVerticalIcon;
  hidden?: boolean;
  /** Whether the row has the action. Every row has it when left out. */
  isAvailable?: (row: T) => boolean;
  onClick: (row: AppRow<T>) => void;
  variant?: "default" | "destructive";
};

/** The actions of a column. They are next to its cell, not inside it, so that the cell stays the same component. */
type ActionsColumnMeta<T extends RowData> = { rowActions: ActionItem<T>[] };

/**
 * The same function for every column. A page makes its columns again each time it
 * reads its rows, and a new function would close an open menu under the pointer.
 */
function RowActionsCell<T extends RowData>({ column, row }: AppCellContext<T>) {
  const { rowActions } = column.columnDef
    .meta as unknown as ActionsColumnMeta<T>;
  const available = rowActions.filter(
    (action) => !action.hidden && (action.isAvailable?.(row.original) ?? true)
  );
  if (available.length === 0) {
    return null;
  }
  return (
    // biome-ignore lint/a11y/useKeyWithClickEvents lint/a11y/noNoninteractiveElementInteractions lint/a11y/noStaticElementInteractions: stopPropagation isolates row actions from row-click delegation
    <div
      className="flex justify-end"
      data-no-row-click
      onClick={(event) => event.stopPropagation()}
    >
      <DropdownMenu>
        <DropdownMenuTrigger
          render={
            <Button aria-label="Row actions" size="icon-sm" variant="ghost" />
          }
        >
          <HugeiconsIcon
            aria-hidden="true"
            className="size-4"
            icon={MoreVerticalIcon}
          />
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end">
          {available.map((action) => (
            <DropdownMenuItem
              key={action.label}
              onClick={() => action.onClick(row)}
              variant={action.variant}
            >
              <HugeiconsIcon
                aria-hidden="true"
                className="size-4"
                icon={action.icon}
              />
              {action.label}
            </DropdownMenuItem>
          ))}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}

/** The menu at the end of a row. A row without an action has no menu. */
export function createActionsColumn<T extends RowData>(
  actions: ActionItem<T>[]
): AppColumnDef<T> {
  return {
    id: "actions",
    header: () => <span className="sr-only">Actions</span>,
    maxSize: 56,
    meta: {
      rowActions: actions,
      // The pinned cell is opaque, so it repeats the row's own hover and selection colors.
      cellClassName:
        "[&[data-pinned=end][data-last-col=end]]:border-s-0! [tr:hover>&]:bg-[color-mix(in_oklab,var(--muted)_50%,var(--background))] [tr[data-state=selected]>&]:bg-muted",
      // The library paints a pinned header in its own shade and draws a line beside it.
      headerClassName:
        "[&[data-pinned=end][data-last-col=end]]:border-s-0! data-pinned:bg-[color-mix(in_oklab,var(--muted)_50%,var(--background))]",
    } as AppColumnDef<T>["meta"],
    size: 56,
    cell: RowActionsCell,
    enableSorting: false,
    enableHiding: false,
  };
}
