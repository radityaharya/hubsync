import {
  CartesianGrid,
  Line,
  LineChart,
  ReferenceLine,
  XAxis,
  YAxis,
} from "recharts"
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from "@/components/ui/chart"
import type { Annotation, Point } from "@/api/schema"
import { niceTimeAxis, tooltipTime } from "@/lib/charts"
import { fmtAxisDuration, fmtClock, fmtDuration } from "@/lib/format"

type Row = { t: number; median: number | null; p99: number | null }

function mergeSeries(median: Point[], p99: Point[]): Row[] {
  const byT = new Map<number, Row>()
  for (const p of median) {
    byT.set(p.t, { t: p.t, median: p.v, p99: null })
  }
  for (const p of p99) {
    const row = byT.get(p.t) ?? { t: p.t, median: null, p99: null }
    row.p99 = p.v
    byT.set(p.t, row)
  }
  return [...byT.values()].sort((a, b) => a.t - b.t)
}

const config: ChartConfig = {
  median: { label: "median", color: "var(--primary)" },
  p99: { label: "p99", color: "var(--foreground)" },
}

export function OverviewLagChart({
  median,
  p99,
  annotations,
  target,
}: {
  median: Point[]
  p99: Point[]
  annotations: Annotation[]
  target: number
}) {
  const data = mergeSeries(median, p99)
  const maxValue = Math.max(target * 2, ...p99.map((p) => p.v), ...median.map((p) => p.v), 1)
  const { max: yMax, ticks } = niceTimeAxis(maxValue, 4)
  const allT = data.map((d) => d.t)
  const minT = allT.length ? Math.min(...allT) : 0
  const maxT = allT.length ? Math.max(...allT) : 1
  const critical = [...p99].sort((a, b) => b.v - a.v)[0]
  const summary =
    `Replication lag over the selected range. Median peaks at ${fmtDuration(Math.max(0, ...median.map((p) => p.v)))}; ` +
    `p99 peaks at ${fmtDuration(critical?.v ?? 0)} against a ${fmtDuration(target)} target.` +
    (annotations.length ? ` Annotations: ${annotations.map((a) => a.label).join(", ")}.` : "")

  return (
    <figure className="m-0" role="img" aria-label={summary}>
      <ChartContainer config={config} className="h-[220px] w-full aspect-auto" initialDimension={{ width: 760, height: 220 }}>
        <LineChart data={data} margin={{ top: 18, right: 12, left: 0, bottom: 4 }}>
          <CartesianGrid stroke="var(--chart-grid)" vertical={false} />
          <XAxis
            dataKey="t"
            type="number"
            domain={[minT, maxT]}
            tickCount={7}
            padding={{ left: 14, right: 14 }}
            tickFormatter={(v: number) => fmtClock(new Date(v * 1000))}
            axisLine={false}
            tickLine={false}
            tick={{ fill: "var(--label)", fontSize: 11, fontFamily: "Geist Mono, monospace" }}
          />
          <YAxis
            domain={[0, yMax]}
            ticks={ticks}
            width={42}
            tickFormatter={(v: number) => fmtAxisDuration(v)}
            axisLine={false}
            tickLine={false}
            tick={{ fill: "var(--label)", fontSize: 11, fontFamily: "Geist Mono, monospace" }}
          />
          <ChartTooltip
            content={
              <ChartTooltipContent
                labelFormatter={(_, payload) => {
                  const d = tooltipTime(payload)
                  return d ? fmtClock(d) : ""
                }}
                formatter={(value, name) => (
                  <div className="flex w-full justify-between gap-3 font-mono text-xs">
                    <span className="text-[#9AA6A2]">{String(name)}</span>
                    <span className="text-[#E8EEEC]">{fmtDuration(Number(value))}</span>
                  </div>
                )}
              />
            }
          />
          <ReferenceLine y={target} stroke="var(--error)" strokeDasharray="4 4" strokeWidth={1} ifOverflow="extendDomain" />
          {annotations.map((a, i) => {
            const color = a.kind === "failing" ? "var(--error)" : a.kind === "pacing" ? "var(--warning)" : "var(--chart-dim)"
            return (
              <ReferenceLine
                key={`${a.t}-${i}`}
                x={a.t}
                stroke={color}
                strokeDasharray="2 3"
                strokeWidth={1}
                label={{
                  value: a.label,
                  position: "insideTop",
                  dy: 14,
                  fill: color,
                  fontSize: 10.5,
                  fontFamily: "Geist Mono, monospace",
                }}
              />
            )
          })}
          <Line
            type="monotone"
            dataKey="p99"
            stroke="var(--color-p99)"
            strokeWidth={1.5}
            dot={false}
            isAnimationActive={false}
            connectNulls
          />
          <Line
            type="monotone"
            dataKey="median"
            stroke="var(--color-median)"
            strokeWidth={1.5}
            dot={false}
            isAnimationActive={false}
            connectNulls
          />
        </LineChart>
      </ChartContainer>
    </figure>
  )
}
