import {
  type DataGridFeatures,
  dataGridFeatures,
} from "@setluca/ui/components/data-grid";
import {
  type CellContext,
  type ColumnDef,
  type Row,
  type RowData,
  type Table,
  type TableOptions,
  useTable,
} from "@tanstack/react-table";

/** A column of a table that the data grid draws. */
export type AppColumnDef<TData extends RowData> = ColumnDef<
  DataGridFeatures,
  TData
>;

/** A row of a table that the data grid draws. */
export type AppRow<TData extends RowData> = Row<DataGridFeatures, TData>;

/** A table that the data grid draws. */
export type AppTable<TData extends RowData> = Table<DataGridFeatures, TData>;

/** What the cell of a column gets. */
export type AppCellContext<TData extends RowData> = CellContext<
  DataGridFeatures,
  TData,
  unknown
>;

/**
 * A table with the features of the data grid. They sort, filter and page the rows in the browser, so a table whose
 * pages come from the server sets `manualPagination`: without it only the first ten rows show.
 */
export function useAppReactTable<TData extends RowData>(
  options: Omit<TableOptions<DataGridFeatures, TData>, "features">
): AppTable<TData> {
  return useTable<DataGridFeatures, TData>({
    ...options,
    features: dataGridFeatures,
  });
}
