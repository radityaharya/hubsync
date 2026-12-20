import { Bar, BarChart, XAxis, YAxis } from "recharts"
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from "@/components/ui/chart"
import type { Point } from "@/api/schema"
import { tooltipTime } from "@/lib/charts"
import { fmtClock, fmtInt } from "@/lib/format"

export function RateBarsChart({
  points,
  color,
  label,
  height = 240,
}: {
  points: Point[]
  color: string
  label: string
  height?: number
}) {
  const data = points.map((p) => ({ t: p.t, v: p.v }))
  const max = Math.max(...points.map((p) => p.v), 1)
  const config: ChartConfig = { v: { label, color } }
  const summary = `${label} over time, ${data.length} bars, peak ${fmtInt(max)} per second.`

  return (
    <figure className="m-0" role="img" aria-label={summary}>
      <ChartContainer config={config} className="w-full aspect-auto" style={{ height }} initialDimension={{ width: 320, height }}>
        <BarChart data={data} margin={{ top: 4, right: 0, left: 0, bottom: 0 }} barCategoryGap={2}>
          <XAxis dataKey="t" hide />
          <YAxis hide domain={[0, max]} />
          <ChartTooltip
            cursor={{ fill: "transparent" }}
            content={
              <ChartTooltipContent
                labelFormatter={(_, payload) => {
                  const d = tooltipTime(payload)
                  return d ? fmtClock(d) : ""
                }}
                formatter={(value) => (
                  <div className="flex w-full justify-between gap-3 font-mono text-xs">
                    <span className="text-[#9AA6A2]">{label}</span>
                    <span className="text-[#E8EEEC]">{fmtInt(Number(value))}/s</span>
                  </div>
                )}
              />
            }
          />
          <Bar dataKey="v" fill={color} isAnimationActive={false} radius={0} />
        </BarChart>
      </ChartContainer>
    </figure>
  )
}
