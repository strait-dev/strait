import { HugeiconsIcon } from "@hugeicons/react";
import {
  DataGrid,
  DataGridContainer,
  DataGridScrollArea,
  DataGridTable,
} from "@strait/ui/components/data-grid";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@strait/ui/components/empty";
import {
  type ColumnDef,
  getCoreRowModel,
  getSortedRowModel,
} from "@tanstack/react-table";
import type { ReactNode } from "react";
import {
  getResourceTableInitialState,
  RESOURCE_TABLE_CLASS_NAMES,
  RESOURCE_TABLE_EMPTY_CLASS_NAME,
} from "@/components/tables/resource-table";
import { useAppReactTable } from "@/hooks/use-app-react-table";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import type { SearchIcon } from "@/lib/icons";
import { useInteractiveRowClickGuard } from "@/lib/table-interactions";

type ResourceGridProps<Row extends { id: string }> = {
  columns: ColumnDef<Row>[];
  empty: { icon: typeof SearchIcon; title: string; description: string };
  /** The paging under the table. */
  footer?: ReactNode;
  label: string;
  onRowClick?: (row: Row) => void;
  rows: Row[];
};

/** A list of a project's things: the table, and what it says without rows. */
export function ResourceGrid<Row extends { id: string }>({
  columns,
  empty,
  footer,
  label,
  onRowClick,
  rows,
}: ResourceGridProps<Row>) {
  const rowClickGuard = useInteractiveRowClickGuard();
  const tableData = useHydratedTableData(rows);
  const table = useAppReactTable({
    data: tableData.data,
    columns,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    manualPagination: true,
    initialState: getResourceTableInitialState(),
    getRowId: (row) => row.id,
  });

  return (
    <section aria-label={label} onClickCapture={rowClickGuard.onClickCapture}>
      <DataGrid
        emptyMessage={
          <Empty className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
            <EmptyHeader>
              <EmptyMedia media="icon" size="lg">
                <HugeiconsIcon
                  className="size-6 text-foreground"
                  icon={empty.icon}
                />
              </EmptyMedia>
              <EmptyTitle>{empty.title}</EmptyTitle>
              <EmptyDescription>{empty.description}</EmptyDescription>
            </EmptyHeader>
          </Empty>
        }
        loading={tableData.isLoading}
        onRowClick={
          onRowClick ? rowClickGuard.guardRowClick(onRowClick) : undefined
        }
        recordCount={tableData.isHydrated ? rows.length : 0}
        table={table}
        tableClassNames={RESOURCE_TABLE_CLASS_NAMES}
      >
        <DataGridContainer>
          <DataGridScrollArea>
            <DataGridTable />
          </DataGridScrollArea>
        </DataGridContainer>
        {footer}
      </DataGrid>
    </section>
  );
}
