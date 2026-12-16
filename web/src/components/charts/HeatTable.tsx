import type { Heat } from "@/api/schema"
import { heatColor } from "@/lib/charts"
import { fmtCompact, fmtInt } from "@/lib/format"
import { conflictCellColors } from "@/lib/state"

// shortColumn turns an ISO hour such as 2026-12-15T18:00:00Z into "18:00" (and
// "15 18:00" when it is the first column or midnight, so the day stays visible).
// Other labels are returned unchanged.
export function shortColumn(col: string, first: boolean): string {
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})/.exec(col)
  if (!m) return col
  const hhmm = `${m[4]}:${m[5]}`
  return first || hhmm === "00:00" ? `${m[3]} ${hhmm}` : hhmm
}

export function ChangesHeatMap({ heat }: { heat: Heat }) {
  const max = Math.max(1, ...heat.rows.flatMap((r) => r.values))
  const step = heat.columns.length > 12 ? Math.ceil(heat.columns.length / 8) : 1
  const template = `140px repeat(${heat.columns.length}, minmax(0, 1fr)) 64px`
  return (
    <div className="px-4 pt-3 pb-3.5">
      <div className="overflow-x-auto">
        <div className="min-w-[640px]">
          <div
            className="m grid items-center gap-0.5 text-[11px] text-[#7F8B87]"
            style={{ gridTemplateColumns: template }}
          >
            <span />
            {heat.columns.map((col, i) => (
              <span key={`${col}-${i}`} className="overflow-hidden text-center whitespace-nowrap" title={col}>
                {i % step === 0 ? shortColumn(col, i === 0) : ""}
              </span>
            ))}
            <span className="text-right">per day</span>
            {heat.rows.map((row) => (
              <HeatRow key={row.name} heat={heat} name={row.name} values={row.values} total={row.total} max={max} />
            ))}
          </div>
          <div className="m mt-2.5 flex items-center justify-end gap-0.75 text-[11px] text-[#7F8B87]">
            fewer
            {["#141B19", "#1C3A30", "#2A5A49", "#4E9A7C", "#8BF0C4"].map((bg, i) => (
              <span
                key={bg}
                className="ml-1 inline-block h-3 w-3"
                style={{ background: bg, marginRight: i === 4 ? 4 : 0 }}
              />
            ))}
            more changes
          </div>
        </div>
      </div>
      {heat.insight && <p className="mt-3 text-[13px] leading-normal text-[#C9D2CF]">{heat.insight}</p>}
    </div>
  )
}

function HeatRow({
  heat,
  name,
  values,
  total,
  max,
}: {
  heat: Heat
  name: string
  values: number[]
  total: number
  max: number
}) {
  return (
    <>
      <span
        className="m overflow-hidden text-ellipsis whitespace-nowrap text-[#C9D2CF]"
        style={{ color: "#C9D2CF" }}
      >
        {name}
      </span>
      {heat.columns.map((col, i) => {
        const value = values[i] ?? 0
        return (
          <span
            key={`${name}-${col}-${i}`}
            className="heat-cell"
            title={`${name} ${col}: ${fmtInt(value)} changes`}
            style={{ background: heatColor(value, max) }}
          />
        )
      })}
      <span className="m text-right text-[#E8EEEC]">{fmtCompact(total)}</span>
    </>
  )
}

export function ConflictsHeatMap({ heat }: { heat: Heat }) {
  const template = `120px repeat(${heat.columns.length}, minmax(0, 1fr))`
  return (
    <div className="px-4 pt-3 pb-3.5">
      <div
        className="m grid items-center gap-0.5 text-[11px] text-[#7F8B87]"
        style={{ gridTemplateColumns: template }}
      >
        <span className="pr-1.5 text-right">zone</span>
        {heat.columns.map((col) => (
          <span key={col} className="text-center">
            {col}
          </span>
        ))}
        {heat.rows.map((row) => (
          <ConflictsRow key={row.name} name={row.name} values={row.values} columns={heat.columns} template={template} />
        ))}
      </div>
      {heat.insight && <p className="mt-3 text-[13px] leading-normal text-[#C9D2CF]">{heat.insight}</p>}
    </div>
  )
}

function ConflictsRow({
  name,
  values,
  columns,
  template,
}: {
  name: string
  values: number[]
  columns: string[]
  template: string
}) {
  void template
  return (
    <>
      <span className="overflow-hidden text-ellipsis whitespace-nowrap text-[#C9D2CF]">{name}</span>
      {columns.map((col, i) => {
        const value = values[i] ?? 0
        const colors = conflictCellColors(value)
        return (
          <span
            key={`${name}-${col}-${i}`}
            className="heat-cell heat-row-zone"
            title={`${name}, zone-${col}: ${value} conflicts`}
            style={{ background: colors.bg, color: colors.fg }}
          >
            {value}
          </span>
        )
      })}
    </>
  )
}
