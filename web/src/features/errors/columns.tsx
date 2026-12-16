import { createColumnHelper } from "@tanstack/react-table"
import type { DeadLetter, ErrorGroup } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { fmtDateTime } from "@/lib/format"

const helper = createColumnHelper<DataTableFeatures, ErrorGroup>()
const deadHelper = createColumnHelper<DataTableFeatures, DeadLetter>()

export function errorGroupColumns() {
  return [
    helper.accessor("kind", {
      header: "kind",
      cell: (info) => <span className="font-mono text-[#9AA6A2]">{info.getValue()}</span>,
    }),
    helper.accessor("title", {
      header: "error",
      cell: (info) => (
        <div>
          <div>{info.getValue()}</div>
          <div className="mt-0.5 font-mono text-[11px] whitespace-normal text-[#7F8B87]">{info.row.original.detail}</div>
        </div>
      ),
    }),
    helper.accessor("channel", {
      header: "channel",
      cell: (info) => <span className="font-mono">{info.getValue() || "—"}</span>,
    }),
    helper.accessor("table", {
      header: "table",
      cell: (info) => <span className="font-mono">{info.getValue() || "—"}</span>,
    }),
    helper.accessor("spokes", {
      header: "spokes",
      enableSorting: false,
      cell: (info) => (
        <span className="font-mono text-xs">
          {info.getValue().slice(0, 4).join(", ")}
          {info.getValue().length > 4 ? ` +${info.getValue().length - 4}` : ""}
        </span>
      ),
    }),
    helper.accessor("batches", {
      header: "batches",
      enableSorting: false,
      cell: (info) => <span className="font-mono">{info.getValue().length}</span>,
    }),
    helper.accessor("first", {
      header: "first seen",
      cell: (info) => <span className="font-mono text-xs">{fmtDateTime(info.getValue())}</span>,
    }),
    helper.accessor("last", {
      header: "last seen",
      cell: (info) => <span className="font-mono text-xs">{fmtDateTime(info.getValue())}</span>,
    }),
    helper.accessor("count", {
      header: "count",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
  ]
}

export function deadLetterColumns() {
  return [
    deadHelper.accessor("id", {
      header: "id",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
    deadHelper.accessor("at", {
      header: "at",
      cell: (info) => <span className="font-mono text-xs">{fmtDateTime(info.getValue())}</span>,
    }),
    deadHelper.accessor("batch_id", {
      header: "batch",
      cell: (info) => <span className="font-mono text-xs">{info.getValue()}</span>,
    }),
    deadHelper.accessor("commit_no", {
      header: "commit",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
    deadHelper.accessor("error", {
      header: "error",
      cell: (info) => <span className="font-mono text-xs whitespace-normal text-[#FF9B9B]">{info.getValue()}</span>,
    }),
    deadHelper.accessor("rows", {
      header: "rows",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
  ]
}
