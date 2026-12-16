import { Bar, BarChart, Cell, XAxis, YAxis } from "recharts"
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from "@/components/ui/chart"
import type { Bucket } from "@/api/schema"
import { fmtCompact, fmtInt } from "@/lib/format"

const BUCKET_COLORS = ["var(--healthy)", "var(--healthy)", "var(--healthy)", "var(--chart-healthy-mid)", "var(--chart-healthy-mid)", "var(--warning)", "var(--error)"]

export function ApplyTimesChart({ buckets }: { buckets: Bucket[] }) {
  const max = Math.max(...buckets.map((b) => b.count), 1)
  const data = buckets.map((b) => ({ label: b.label, count: b.count }))
  const config: ChartConfig = { count: { label: "batches", color: "var(--healthy)" } }
  const summary = `Batch apply times at hub: ${buckets.map((b) => `${b.label} ${fmtInt(b.count)}`).join(", ")}.`

  return (
    <figure className="m-0" role="img" aria-label={summary}>
      <ChartContainer config={config} className="h-[140px] w-full aspect-auto" initialDimension={{ width: 360, height: 140 }}>
        <BarChart data={data} margin={{ top: 18, right: 4, left: 4, bottom: 2 }}>
          <XAxis
            dataKey="label"
            axisLine={{ stroke: "var(--border)" }}
            tickLine={false}
            interval={0}
            tick={{ fill: "var(--label)", fontSize: 9, fontFamily: "Geist Mono, monospace" }}
          />
          <YAxis hide domain={[0, max]} />
          <ChartTooltip
            cursor={{ fill: "transparent" }}
            content={
              <ChartTooltipContent
                formatter={(value) => (
                  <div className="flex w-full justify-between gap-3 font-mono text-xs">
                    <span className="text-[#9AA6A2]">batches</span>
                    <span className="text-[#E8EEEC]">{fmtInt(Number(value))}</span>
                  </div>
                )}
              />
            }
          />
          <Bar dataKey="count" isAnimationActive={false} radius={0} label={{ position: "top", fill: "var(--muted-foreground)", fontSize: 11, fontFamily: "Geist Mono, monospace", formatter: (v: unknown) => fmtCompact(Number(v)) }}>
            {data.map((_, i) => (
              <Cell key={i} fill={BUCKET_COLORS[i] ?? "#2C5244"} />
            ))}
          </Bar>
        </BarChart>
      </ChartContainer>
    </figure>
  )
}
