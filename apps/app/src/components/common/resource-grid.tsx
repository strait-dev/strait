import {
  DataGrid,
  DataGridContainer,
  DataGridScrollArea,
  DataGridTable,
} from "@setluca/ui/components/data-grid";
import type { ReactNode } from "react";
import {
  getResourceTableInitialState,
  RESOURCE_TABLE_CLASS_NAMES,
} from "@/components/tables/resource-table";
import { TableEmpty } from "@/components/tables/table-empty";
import {
  type AppColumnDef,
  useAppReactTable,
} from "@/hooks/use-app-react-table";
import { useHydratedTableData } from "@/hooks/use-hydrated-table-data";
import type { SearchIcon } from "@/lib/icons";
import { useInteractiveRowClickGuard } from "@/lib/table-interactions";

type ResourceGridProps<Row extends { id: string }> = {
  columns: AppColumnDef<Row>[];
  empty: {
    icon: typeof SearchIcon;
    title: string;
    description: string;
    /** The page of the documentation that teaches this, and the text of its link. */
    docs?: { label: string; path: string };
    /** Set while a search or a filter is on. */
    onClearFilters?: () => void;
  };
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
    manualPagination: true,
    initialState: getResourceTableInitialState(),
    getRowId: (row) => row.id,
  });

  return (
    <section aria-label={label} onClickCapture={rowClickGuard.onClickCapture}>
      <DataGrid
        emptyMessage={<TableEmpty {...empty} />}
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
