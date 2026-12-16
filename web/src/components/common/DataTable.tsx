import { Fragment, type ReactNode } from "react"
import {
  createSortedRowModel,
  flexRender,
  rowSortingFeature,
  sortFn_alphanumeric,
  sortFn_basic,
  tableFeatures,
  useTable,
  type ColumnDef,
  type RowData,
  type SortingState,
} from "@tanstack/react-table"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { cn } from "cn"

export const dataTableFeatures = tableFeatures({
  rowSortingFeature,
  sortedRowModel: createSortedRowModel(),
  sortFns: {
    alphanumeric: sortFn_alphanumeric,
    basic: sortFn_basic,
  },
  columnMeta: {} as { align?: "left" | "right" },
})

export type DataTableFeatures = typeof dataTableFeatures

export type DataTableProps<TData extends RowData> = {
  // TanStack column cell contexts are invariant in TValue; column definitions
  // come from createColumnHelper with concrete per-column value types.
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  columns: ColumnDef<DataTableFeatures, TData, any>[]
  data: TData[]
  getRowId?: (row: TData, index: number) => string
  onRowClick?: (row: TData) => void
  initialSorting?: SortingState
  emptyLabel?: ReactNode
  minWidth?: string
  className?: string
  rowClassName?: (row: TData) => string | undefined
  expandedRow?: { id: string; content: ReactNode } | null
}

export function SortHeader({
  children,
  direction,
  sortable,
  onClick,
  align = "left",
}: {
  children: ReactNode
  direction: false | "asc" | "desc"
  sortable: boolean
  onClick?: (event: unknown) => void
  align?: "left" | "right"
}) {
  if (!sortable) {
    return <span className={`block ${align === "right" ? "text-right" : ""}`}>{children}</span>
  }
  return (
    <button
      type="button"
      onClick={onClick}
      className={cn(
        "flex w-full cursor-pointer items-center gap-0.5 border-0 bg-transparent p-0 text-left font-mono text-[11px] font-normal text-[#7F8B87] hover:text-[#E8EEEC]",
        align === "right" && "justify-end",
      )}
      aria-label={`Sort by ${typeof children === "string" ? children : ""}${direction ? `, currently ${direction}ending` : ""}`}
    >
      {children}
      {direction !== false && (
        <span aria-hidden="true" className="text-[10px] text-[#5C6A66]">
          {direction === "asc" ? "↑" : "↓"}
        </span>
      )}
    </button>
  )
}

export function DataTable<TData extends RowData>({
  columns,
  data,
  getRowId,
  onRowClick,
  initialSorting,
  emptyLabel = "No rows",
  minWidth,
  className,
  rowClassName,
  expandedRow,
}: DataTableProps<TData>) {
  const table = useTable({
    features: dataTableFeatures,
    data,
    columns,
    getRowId,
    initialState: initialSorting ? { sorting: initialSorting } : undefined,
  })

  const headerGroups = table.getHeaderGroups()
  const rows = table.getRowModel().rows

  return (
    <div className={cn("overflow-x-auto", className)}>
      <Table className="tbl" style={minWidth ? { minWidth } : undefined}>
        <TableHeader>
          {headerGroups.map((headerGroup) => (
            <TableRow key={headerGroup.id} className="border-0 hover:bg-transparent">
              {headerGroup.headers.map((header) => {
                const sorted = header.column.getIsSorted()
                const align = header.column.columnDef.meta?.align ?? "left"
                return (
                  <TableHead
                    key={header.id}
                    scope="col"
                    className={cn(
                      "sticky top-0 z-10 h-auto border-b border-[#1E2624] bg-[#111615] px-3.5 py-2",
                      align === "right" && "text-right",
                    )}
                  >
                    {header.isPlaceholder ? null : (
                      <SortHeader
                        direction={sorted}
                        sortable={header.column.getCanSort()}
                        onClick={header.column.getToggleSortingHandler()}
                        align={align}
                      >
                        {flexRender(header.column.columnDef.header, header.getContext())}
                      </SortHeader>
                    )}
                  </TableHead>
                )
              })}
            </TableRow>
          ))}
        </TableHeader>
        <TableBody>
          {rows.length === 0 && (
            <TableRow className="border-0 hover:bg-transparent">
              <TableCell colSpan={columns.length} className="!py-8 !text-center !text-[#7F8B87]">
                {emptyLabel}
              </TableCell>
            </TableRow>
          )}
          {rows.map((row) => (
            <Fragment key={row.id}>
              <TableRow
                onClick={
                  onRowClick
                    ? (event) => {
                        const target = event.target as HTMLElement | null
                        if (target?.closest("a,button,input,select,label")) return
                        onRowClick(row.original)
                      }
                    : undefined
                }
                className={cn(
                  "border-b border-[#18201E] hover:bg-[#141A18]",
                  onRowClick && "cursor-pointer",
                  rowClassName?.(row.original),
                )}
              >
                {row.getAllCells().map((cell) => {
                  const align = cell.column.columnDef.meta?.align ?? "left"
                  return (
                    <TableCell key={cell.id} className={cn(align === "right" && "text-right")}>
                      {flexRender(cell.column.columnDef.cell, cell.getContext())}
                    </TableCell>
                  )
                })}
              </TableRow>
              {expandedRow && expandedRow.id === row.id && (
                <TableRow key={row.id + "-expanded"} className="border-b border-[#18201E] hover:bg-transparent">
                  <TableCell colSpan={columns.length} className="!whitespace-normal !bg-[#0E1312] !p-0">
                    {expandedRow.content}
                  </TableCell>
                </TableRow>
              )}
            </Fragment>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}
