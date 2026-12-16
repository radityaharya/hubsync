import { createColumnHelper } from "@tanstack/react-table"
import { Link } from "@tanstack/react-router"
import type { SpokeRow } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { NullValue } from "@/components/common/NullValue"
import { fmtDuration, fmtInt } from "@/lib/format"
import { stateColors, stateLabel } from "@/lib/state"

const helper = createColumnHelper<DataTableFeatures, SpokeRow>()

export function furthestBehindColumns() {
  return [
    helper.accessor("id", {
      header: "spoke",
      cell: (info) => (
        <Link to="/spokes/$spokeId" params={{ spokeId: info.getValue() }} className="font-mono">
          {info.getValue()}
        </Link>
      ),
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
    helper.accessor("waiting_to_hub", {
      header: "waiting to hub",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const value = info.getValue()
        return value === null ? <NullValue /> : <span className="font-mono">{fmtInt(value)}</span>
      },
    }),
    helper.accessor("waiting_to_spoke", {
      header: "waiting to spoke",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => <span className="font-mono">{fmtInt(info.getValue())}</span>,
    }),
    helper.accessor("last_seen_seconds", {
      header: "last seen",
      sortFn: "basic",
      meta: { align: "right" },
      cell: (info) => {
        const row = info.row.original
        if (row.last_seen_seconds !== null) {
          return <span className="font-mono">{fmtDuration(row.last_seen_seconds)}</span>
        }
        const lastSeen = row.last_seen
        if (!lastSeen) return <NullValue />
        return <span className="font-mono">{fmtDuration(Math.max(0, (Date.now() - lastSeen.getTime()) / 1000))}</span>
      },
    }),
    helper.accessor("agent_version", {
      header: "agent",
      cell: (info) => <span className="font-mono">{info.getValue()}</span>,
    }),
  ]
}
