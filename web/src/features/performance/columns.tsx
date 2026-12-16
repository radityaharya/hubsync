import { createColumnHelper } from "@tanstack/react-table"
import type { NetworkRow } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { NullValue } from "@/components/common/NullValue"
import { fmtInt, fmtMultiplier, fmtPct } from "@/lib/format"

const helper = createColumnHelper<DataTableFeatures, NetworkRow>()

function rttCell(ms: number | null, warnAt = 1000) {
  if (ms === null) return <NullValue />
  return (
    <span className="font-mono" style={{ color: ms >= warnAt ? "#FBBF24" : undefined }}>
      {ms >= 1000 ? `${Number((ms / 1000).toFixed(1))}s` : `${Math.round(ms)}ms`}
    </span>
  )
}

export function networkColumns() {
  return [
    helper.accessor("spoke", {
      header: "spoke",
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
    helper.accessor("sent_today_rows", {
      header: "rows sent today",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{fmtInt(info.getValue())}</span>,
    }),
    helper.accessor("compression", {
      header: "compression",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const value = info.getValue()
        return value === null ? <NullValue /> : <span className="font-mono">{fmtMultiplier(value)}</span>
      },
    }),
    helper.accessor("rtt_ms", {
      header: "rtt",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => rttCell(info.getValue(), 1000),
    }),
    helper.accessor("retry_rate", {
      header: "retries",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const value = info.getValue()
        if (value === null) return <NullValue />
        return (
          <span className="font-mono" style={{ color: value >= 0.05 ? "#FBBF24" : undefined }}>
            {fmtPct(value, 1)}
          </span>
        )
      },
    }),
    helper.accessor("timeouts", {
      header: "timeouts",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const value = info.getValue()
        if (value === null) return <NullValue />
        return (
          <span className="font-mono" style={{ color: value > 0 ? "#FBBF24" : undefined }}>
            {fmtInt(value)}
          </span>
        )
      },
    }),
  ]
}
