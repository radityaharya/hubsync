import { CartesianGrid, Line, LineChart, XAxis, YAxis } from "recharts"
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from "@/components/ui/chart"
import type { Point } from "@/api/schema"
import { niceTimeAxis, tooltipTime } from "@/lib/charts"
import { fmtAxisDuration, fmtClock, fmtDuration } from "@/lib/format"

const config: ChartConfig = {
  send: { label: "sending to hub", color: "var(--primary)" },
  receive: { label: "receiving from hub", color: "var(--foreground)" },
}

type Row = { t: number; send: number | null; receive: number | null }

function merge(send: Point[], receive: Point[]): Row[] {
  const byT = new Map<number, Row>()
  for (const p of send) byT.set(p.t, { t: p.t, send: p.v, receive: null })
  for (const p of receive) {
    const row = byT.get(p.t) ?? { t: p.t, send: null, receive: null }
    row.receive = p.v
    byT.set(p.t, row)
  }
  return [...byT.values()].sort((a, b) => a.t - b.t)
}

export function SpokeLagChart({ send, receive }: { send: Point[]; receive: Point[] }) {
  const data = merge(send, receive)
  const maxValue = Math.max(1, ...send.map((p) => p.v), ...receive.map((p) => p.v))
  const { max: yMax, ticks } = niceTimeAxis(maxValue, 3)
  const allT = data.map((d) => d.t)
  const minT = allT.length ? Math.min(...allT) : 0
  const maxT = allT.length ? Math.max(...allT) : 1
  const maxSend = Math.max(0, ...send.map((p) => p.v))
  const maxReceive = Math.max(0, ...receive.map((p) => p.v))
  const summary = `Lag on this spoke: sending to hub peaks at ${fmtDuration(maxSend)}, receiving from hub peaks at ${fmtDuration(maxReceive)}.`

  return (
    <figure className="m-0" role="img" aria-label={summary}>
      <ChartContainer config={config} className="h-[160px] w-full aspect-auto" initialDimension={{ width: 560, height: 160 }}>
        <LineChart data={data} margin={{ top: 6, right: 8, left: 0, bottom: 4 }}>
          <CartesianGrid stroke="var(--chart-grid)" vertical={false} />
          <XAxis
            dataKey="t"
            type="number"
            domain={[minT, maxT]}
            tickCount={5}
            padding={{ left: 14, right: 14 }}
            tickFormatter={(v: number) => fmtClock(new Date(v * 1000))}
            axisLine={false}
            tickLine={false}
            tick={{ fill: "var(--label)", fontSize: 11, fontFamily: "Geist Mono, monospace" }}
          />
          <YAxis
            domain={[0, yMax]}
            ticks={ticks}
            width={40}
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
          <Line
            type="monotone"
            dataKey="send"
            stroke="var(--color-send)"
            strokeWidth={1.5}
            dot={false}
            isAnimationActive={false}
            connectNulls
          />
          <Line
            type="monotone"
            dataKey="receive"
            stroke="var(--color-receive)"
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
