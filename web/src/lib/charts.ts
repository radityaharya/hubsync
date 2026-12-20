// Pure chart scale helpers shared by the hand-written SVG/CSS charts and tests.

export function niceCeil(values: number[], minimum = 1): number {
  let max = minimum
  for (const v of values) {
    if (Number.isFinite(v) && v > max) max = v
  }
  const magnitude = Math.pow(10, Math.floor(Math.log10(max)))
  const normalized = max / magnitude
  const steps = [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]
  const step = steps.find((s) => s >= normalized) ?? 10
  return step * magnitude
}

export function axisTicks(max: number, count = 4): number[] {
  const ticks: number[] = []
  for (let i = 0; i <= count; i++) ticks.push((max * i) / count)
  return ticks
}

const TIME_STEPS = [
  1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 604800,
]

// niceTimeAxis picks y-axis ticks for a duration in seconds on round human
// steps (10m, 20m, 30m), not equal quarters (8.3m, 16.7m). The axis never
// ends below 60 s so a quiet fleet still gets a readable scale.
export function niceTimeAxis(maxSeconds: number, maxIntervals = 4): { max: number; ticks: number[] } {
  const value = Number.isFinite(maxSeconds) ? Math.max(maxSeconds, 60) : 60
  const step = TIME_STEPS.find((st) => Math.ceil(value / st) <= maxIntervals) ?? TIME_STEPS[TIME_STEPS.length - 1]
  const n = Math.ceil(value / step)
  const ticks: number[] = []
  for (let i = 0; i <= n; i++) ticks.push(i * step)
  return { max: n * step, ticks }
}

export function scaleY(value: number, max: number, height: number, pad = 0): number {
  if (max <= 0) return height - pad
  const clamped = Math.max(0, Math.min(value, max))
  return height - pad - (clamped / max) * (height - pad * 2)
}

export function scaleX(index: number, count: number, width: number): number {
  if (count <= 1) return 0
  return (index * width) / (count - 1)
}

export function linePathData(values: number[], width: number, height: number, max: number, pad = 2): string {
  if (!values.length) return ""
  const safeMax = max > 0 ? max : 1
  return values
    .map((v, i) => {
      const x = scaleX(i, values.length, width).toFixed(1)
      const y = scaleY(v, safeMax, height, pad).toFixed(1)
      return `${i === 0 ? "M" : "L"}${x} ${y}`
    })
    .join(" ")
}

export function sparklinePoints(values: number[], width = 80, height = 18, pad = 2): string {
  if (!values.length) return ""
  const max = Math.max(...values.filter(Number.isFinite), 1)
  return values
    .map((v, i) => {
      const x = scaleX(i, values.length, width).toFixed(1)
      const y = (height - pad - (Math.max(0, v) / max) * (height - pad * 2)).toFixed(1)
      return `${x},${y}`
    })
    .join(" ")
}

// Design heat levels: 0..4 based on the ratio to the maximum value.
export function heatLevel(value: number, max: number): 0 | 1 | 2 | 3 | 4 {
  if (max <= 0 || value <= 0) return 0
  const x = value / max
  if (x > 0.8) return 4
  if (x > 0.5) return 3
  if (x > 0.25) return 2
  if (x > 0.06) return 1
  return 0
}

export const HEAT_LEVEL_COLORS = ["#141B19", "#1C3A30", "#2A5A49", "#4E9A7C", "#8BF0C4"] as const

export function heatColor(value: number, max: number): string {
  return HEAT_LEVEL_COLORS[heatLevel(value, max)]
}

// Topology radial: distance from the hub grows with log-ish lag, clamped.
export function topologyRadiusFraction(lagSeconds: number, state: string): number {
  if (state === "disconnected") return 0.46
  if (state === "failing" || state === "schema_behind") return 0.42
  const clamped = Math.max(0, Math.min(lagSeconds, 300))
  if (clamped <= 1) return 0.1 + clamped * 0.03
  if (clamped <= 30) return 0.13 + ((clamped - 1) / 29) * 0.14
  return 0.27 + ((clamped - 30) / 270) * 0.13
}

// tooltipTime reads the hovered row's `t` (unix seconds) from a recharts
// tooltip payload. ChartTooltipContent passes labelFormatter the series label,
// not the x value, so the time has to come from the row itself.
export function tooltipTime(payload: ReadonlyArray<{ payload?: unknown }> | undefined): Date | null {
  const row = payload?.[0]?.payload as { t?: unknown } | undefined
  const t = row?.t
  return typeof t === "number" && Number.isFinite(t) ? new Date(t * 1000) : null
}
