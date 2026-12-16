import { createColumnHelper } from "@tanstack/react-table"
import type { ConflictRow } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { fmtDateTime } from "@/lib/format"

const helper = createColumnHelper<DataTableFeatures, ConflictRow>()

export function conflictColumns(expandedId: number | null, onToggle: (id: number) => void) {
  return [
    helper.accessor("at", {
      header: "at",
      cell: (info) => <span className="font-mono text-xs">{fmtDateTime(info.getValue())}</span>,
    }),
    helper.accessor("table", {
      header: "table",
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
    helper.accessor("pk", {
      header: "primary key",
      enableSorting: false,
      cell: (info) => (
        <span className="font-mono text-xs text-[#C9D2CF]">
          {Object.entries(info.getValue())
            .map(([k, v]) => `${k}=${v}`)
            .join(", ")}
        </span>
      ),
    }),
    helper.accessor("origin", {
      header: "origin",
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
    helper.accessor("decision", {
      header: "decision",
      cell: (info) => {
        const value = info.getValue()
        return (
          <span className="font-mono text-xs" style={{ color: value === "incoming_won" ? "#8BF0C4" : "#FBBF24" }}>
            {value === "incoming_won" ? "incoming won" : value === "local_won" ? "local won" : value}
          </span>
        )
      },
    }),
    helper.accessor("fields", {
      header: "diff",
      enableSorting: false,
      meta: { align: "right" },
      cell: (info) => {
        const expanded = expandedId === info.row.original.id
        return (
          <button
            type="button"
            className="cursor-pointer border-0 bg-transparent p-0 font-mono text-xs text-[#8BF0C4] hover:underline"
            aria-expanded={expanded}
            aria-label={`${expanded ? "Hide" : "Show"} diff for conflict ${info.row.original.id}`}
            onClick={() => onToggle(info.row.original.id)}
          >
            {info.getValue().length} {info.getValue().length === 1 ? "field" : "fields"} {expanded ? "▴" : "▾"}
          </button>
        )
      },
    }),
  ]
}
