import type { Bucket, TopoSpoke } from "@/api/schema"
import { stateColors, stateLabel, stateTone } from "@/lib/state"
import { topologyRadiusFraction } from "@/lib/charts"
import { fmtDuration } from "@/lib/format"

const RING_RADII = [10, 18, 26, 34, 41, 46]

function zoneIndex(zone: string, zones: string[]): number {
  const m = zone.match(/-([a-z])$/)
  if (m) return m[1].charCodeAt(0) - 97
  const idx = zones.indexOf(zone)
  return idx >= 0 ? idx : 0
}

function hashId(id: string): number {
  let h = 0
  for (let i = 0; i < id.length; i++) h = (h * 31 + id.charCodeAt(i)) % 1000
  return h
}

const LEGEND_COLORS: Record<string, { bg: string; border: string }> = {
  "under 5s": { bg: "#2C5244", border: "#2C5244" },
  "5-30s": { bg: "#4E8A72", border: "#4E8A72" },
  "30s-5m": { bg: "#FBBF24", border: "#FBBF24" },
  failing: { bg: "#FF6B6B", border: "#FF6B6B" },
  disconnected: { bg: "transparent", border: "#9AA6A2" },
}

export function TopologyGraph({
  spokes,
  counts,
  onOpen,
}: {
  spokes: TopoSpoke[]
  counts: Bucket[]
  onOpen: (id: string) => void
}) {
  const zones = [...new Set(spokes.map((s) => s.zone))].sort()
  const errorStates = new Set(["failing", "schema_behind", "blocked"])
  const failingNamed = spokes.filter((s) => errorStates.has(s.state)).sort((a, b) => a.id.localeCompare(b.id))
  const offlineNamed = spokes
    .filter((s) => s.state === "disconnected")
    .sort((a, b) => Number(b.id === "spoke-064") - Number(a.id === "spoke-064") || a.id.localeCompare(b.id))
    .slice(0, 1)
  const named = [...failingNamed, ...offlineNamed].slice(0, 8)
  const legendSummary = counts.map((c) => `${c.label} ${c.count}`).join(", ")
  const summary = `Topology of ${spokes.length} spokes around the hub; ${legendSummary}.`

  const points = spokes.map((s) => {
    const h = hashId(s.id)
    const zi = zoneIndex(s.zone, zones)
    const jitterAngle = ((h % 17) - 8) * 0.9
    const angle = ((zi * 45 + 22.5 + jitterAngle) * Math.PI) / 180
    const baseRadius = topologyRadiusFraction(s.lag_seconds, s.state) * 100
    const radius = Math.max(4, Math.min(47, baseRadius + ((h % 7) - 3) * 0.5))
    const xPct = 50 + radius * Math.cos(angle)
    const yPct = 50 + radius * Math.sin(angle)
    return { spoke: s, xPct, yPct, h }
  })
  const byId = new Map(points.map((p) => [p.spoke.id, p]))

  return (
    <div className="flex flex-col items-center gap-2.5 px-3 pt-2.5 pb-3">
      <div className="relative aspect-square w-full max-w-[400px]" role="group" aria-label="Spoke topology">
        <svg viewBox="-18 -18 436 436" className="absolute inset-0 h-full w-full" role="img" aria-label={summary}>
          {RING_RADII.map((r) => (
            <circle
              key={r}
              cx="200"
              cy="200"
              r={r * 4}
              fill="none"
              stroke="#1E2826"
              strokeWidth="1"
              strokeDasharray="3 3"
              vectorEffect="non-scaling-stroke"
            />
          ))}
          {Array.from({ length: 8 }, (_, g) => {
            const rad = (g * 45 * Math.PI) / 180
            return (
              <line
                key={g}
                x1="200"
                y1="200"
                x2={200 + Math.cos(rad) * 192}
                y2={200 + Math.sin(rad) * 192}
                stroke="#18201E"
                strokeWidth="1"
                vectorEffect="non-scaling-stroke"
              />
            )
          })}
          {Array.from({ length: 8 }, (_, g) => {
            const rad = ((g * 45 + 22.5) * Math.PI) / 180
            const x = 200 + Math.cos(rad) * 184
            const y = 200 + Math.sin(rad) * 184
            const zoneName = "zone-" + String.fromCharCode(97 + g)
            return (
              <text
                key={g}
                x={x}
                y={y}
                textAnchor="middle"
                dominantBaseline="middle"
                fill="#7F8B87"
                fontSize="10.5"
                fontFamily="Geist Mono, monospace"
              >
                {zoneName}
              </text>
            )
          })}
          {points.map(({ spoke, xPct, yPct, h }) => {
            const colors = stateColors(spoke.state)
            const tone = stateTone(spoke.state)
            const r = tone === "hollow" ? 2.2 : tone === "error" ? 3.5 : 2.5
            const cx = (xPct / 100) * 400
            const cy = (yPct / 100) * 400
            return (
              <circle
                key={spoke.id}
                cx={cx}
                cy={cy}
                r={r + (h % 3) * 0.3}
                fill={colors.dotBg}
                stroke={colors.dotBorder}
                strokeWidth="1"
                className="cursor-pointer"
                onClick={() => onOpen(spoke.id)}
                tabIndex={-1}
              >
                <title>{`${spoke.id}, ${spoke.zone}, ${fmtDuration(spoke.lag_seconds)}, ${stateLabel(spoke.state, "")}`}</title>
              </circle>
            )
          })}
        </svg>
        <span className="pointer-events-none absolute top-1/2 left-1/2 -translate-x-1/2 -translate-y-1/2 bg-[#E8EEEC] px-2.5 py-1.5 font-mono text-xs font-medium text-[#0C100F]">
          hub
        </span>
        {named.map((s) => {
          const p = byId.get(s.id)
          if (!p) return null
          const tone = stateTone(s.state)
          return (
            <button
              key={s.id}
              type="button"
              onClick={() => onOpen(s.id)}
              title={`Open ${s.id}`}
              aria-label={`Open ${s.id}, ${s.zone}, ${stateLabel(s.state, "")}`}
              className="absolute cursor-pointer border-0 bg-[#111615] px-1 py-0 font-mono text-[11px] whitespace-nowrap hover:underline"
              style={{
                left: `${p.xPct}%`,
                top: `${p.yPct}%`,
                transform: "translate(8px, -50%)",
                color: tone === "error" ? "#FF9B9B" : tone === "hollow" ? "#9AA6A2" : "#FBBF24",
              }}
            >
              {s.id}
            </button>
          )
        })}
      </div>
      <div className="flex flex-wrap justify-center gap-x-3 gap-y-1 font-mono text-[11px] text-[#9AA6A2]">
        {counts.map((c) => {
          const color = LEGEND_COLORS[c.label] ?? { bg: "#2C5244", border: "#2C5244" }
          return (
            <span key={c.label} className="inline-flex items-center gap-1.5">
              <span
                aria-hidden="true"
                className="inline-block h-2 w-2 box-border"
                style={{ background: color.bg, border: `1px solid ${color.border}` }}
              />
              {c.label} <span className="text-[#E8EEEC]">{c.count}</span>
            </span>
          )
        })}
      </div>
    </div>
  )
}
