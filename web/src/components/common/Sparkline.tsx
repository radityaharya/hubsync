import { sparklinePoints } from "@/lib/charts"

export function Sparkline({
  values,
  width = 80,
  height = 18,
  stroke = "#8BF0C4",
  label,
  className,
  strokeWidth = 1.2,
}: {
  values: number[]
  width?: number
  height?: number
  stroke?: string
  label?: string
  className?: string
  strokeWidth?: number
}) {
  if (!values.length) return null
  const points = sparklinePoints(values, width, height, 2)
  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      preserveAspectRatio="none"
      className={className}
      style={{ width: width === 80 ? "60px" : `${width}px`, height: `${height}px`, display: "block" }}
      role={label ? "img" : undefined}
      aria-label={label}
      aria-hidden={label ? undefined : true}
    >
      <polyline points={points} fill="none" stroke={stroke} strokeWidth={strokeWidth} vectorEffect="non-scaling-stroke" />
    </svg>
  )
}

export function TileSparkline({
  values,
  stroke,
  label,
}: {
  values: number[]
  stroke: string
  label?: string
}) {
  if (!values.length) return <span className="lbl">no history</span>
  const width = 120
  const height = 30
  const max = Math.max(...values.filter(Number.isFinite), 1)
  const points = values
    .map((v, i) => {
      const x = ((i * width) / (values.length - 1 || 1)).toFixed(1)
      const y = (28 - (Math.max(0, v) / max) * 26).toFixed(1)
      return `${x},${y}`
    })
    .join(" ")
  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      preserveAspectRatio="none"
      style={{ width: "120px", height: "30px", display: "block" }}
      role="img"
      aria-label={label ?? `sparkline, latest ${values[values.length - 1]}`}
    >
      <polyline points={points} fill="none" stroke={stroke} strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
    </svg>
  )
}
