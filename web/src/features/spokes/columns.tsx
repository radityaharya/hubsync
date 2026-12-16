import { createColumnHelper } from "@tanstack/react-table"
import { Link } from "@tanstack/react-router"
import type { SpokeRow } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { NullValue } from "@/components/common/NullValue"
import { Sparkline } from "@/components/common/Sparkline"
import { fmtDuration, fmtInt } from "@/lib/format"
import { stateColors, stateLabel } from "@/lib/state"

const helper = createColumnHelper<DataTableFeatures, SpokeRow>()

export function spokeColumns(latestAgent = "0.4.0", latestSchema = 13) {
  return [
    helper.accessor("id", {
      header: "spoke",
      cell: (info) => {
        const row = info.row.original
        return (
          <span className="font-mono">
            <Link to="/spokes/$spokeId" params={{ spokeId: row.id }}>
              {row.id}
            </Link>{" "}
            <span className="font-sans text-[#7F8B87]">{row.zone}</span>
          </span>
        )
      },
    }),
    helper.accessor("state", {
      header: "state",
      cell: (info) => {
        const row = info.row.original
        const colors = stateColors(row.state)
        return (
          <span className="inline-flex items-center gap-2">
            <span
              aria-hidden="true"
              className="inline-block h-2 w-2 box-border"
              style={{ background: colors.dotBg, border: `1px solid ${colors.dotBorder}` }}
            />
            {stateLabel(row.state, row.state_detail)}
          </span>
        )
      },
      sortFn: (a, b) => a.original.state.localeCompare(b.original.state),
    }),
    helper.accessor("lag_seconds", {
      header: "lag",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const row = info.row.original
        const colors = stateColors(row.state)
        return (
          <span className="font-mono" style={{ color: colors.lag }}>
            {fmtDuration(row.lag_seconds)}
          </span>
        )
      },
    }),
    helper.accessor("lag_series", {
      header: "lag, 6h",
      enableSorting: false,
      cell: (info) => {
        const row = info.row.original
        const colors = stateColors(row.state)
        return (
          <Sparkline
            values={row.lag_series.map((p) => p.v)}
            stroke={colors.spark}
            label={`Lag for ${row.id} over 6 hours`}
          />
        )
      },
    }),
    helper.accessor("waiting_to_hub", {
      header: "to hub",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const value = info.getValue()
        return value === null ? <NullValue /> : <span className="font-mono">{fmtInt(value)}</span>
      },
    }),
    helper.accessor("waiting_to_spoke", {
      header: "to spoke",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{fmtInt(info.getValue())}</span>,
    }),
    helper.accessor("last_seen_seconds", {
      header: "seen",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const row = info.row.original
        if (row.last_seen_seconds !== null) {
          return <span className="font-mono">{fmtDuration(row.last_seen_seconds)}</span>
        }
        if (!row.last_seen) return <NullValue />
        return (
          <span className="font-mono">
            {fmtDuration(Math.max(0, (Date.now() - row.last_seen.getTime()) / 1000))}
          </span>
        )
      },
    }),
    helper.accessor("agent_version", {
      header: "version",
      cell: (info) => {
        const row = info.row.original
        const oldAgent = row.agent_version !== latestAgent
        const oldSchema = row.schema_version !== null && row.schema_version !== latestSchema
        const color = oldSchema ? "#FF9B9B" : oldAgent ? "#FBBF24" : "#9AA6A2"
        return (
          <span className="font-mono" style={{ color }}>
            {row.agent_version}, {row.schema_version === null ? "schema not collected" : `v${row.schema_version}`}
          </span>
        )
      },
      sortFn: (a, b) => a.original.agent_version.localeCompare(b.original.agent_version),
    }),
  ]
}
