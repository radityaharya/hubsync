import { createColumnHelper } from "@tanstack/react-table"
import type { Queue } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { fmtInt } from "@/lib/format"
import { queueStateColor } from "@/lib/state"

const helper = createColumnHelper<DataTableFeatures, Queue>()

export function queueColumns() {
  return [
    helper.accessor("channel", {
      header: "channel",
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
    helper.accessor("direction", {
      header: "direction",
      cell: (info) => <span className="font-mono text-[#9AA6A2]">{info.getValue()}</span>,
    }),
    helper.accessor("behind", {
      header: "behind",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const row = info.row.original
        const behind = info.getValue()
        return (
          <span className="font-mono" style={{ color: row.state === "blocked" ? "#FF6B6B" : undefined }}>
            {behind > 0 ? `${fmtInt(behind)} ${behind === 1 ? "change" : "changes"}` : "0"}
          </span>
        )
      },
    }),
    helper.accessor("state", {
      header: "state",
      cell: (info) => {
        const value = info.getValue()
        return (
          <span className="inline-flex items-center gap-2">
            <span
              aria-hidden="true"
              className="inline-block h-2 w-2"
              style={{ background: queueStateColor(value) }}
            />
            {value}
          </span>
        )
      },
    }),
  ]
}
