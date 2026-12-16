import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import type { Range } from "@/api/schema"

const RANGES: Range[] = ["1h", "6h", "24h", "7d"]

export function RangeSwitcher({
  value,
  onChange,
  ariaLabel = "Time range",
}: {
  value: Range
  onChange: (range: Range) => void
  ariaLabel?: string
}) {
  return (
    <ToggleGroup
      value={[value]}
      onValueChange={(values: unknown[]) => {
        const next = values[0]
        if (typeof next === "string" && (RANGES as string[]).includes(next) && next !== value) {
          onChange(next as Range)
        }
      }}
      aria-label={ariaLabel}
      spacing={0}
      className="flex w-fit flex-row items-center gap-0 rounded-none border border-[#26302D] bg-transparent p-0"
    >
      {RANGES.map((range, i) => (
        <ToggleGroupItem
          key={range}
          value={range}
          aria-label={`Range ${range}`}
          className={`h-[30px] rounded-none border-0 px-3 font-mono text-xs text-[#9AA6A2] hover:bg-[#141A18] hover:text-[#E8EEEC] data-[pressed]:bg-[#E8EEEC] data-[pressed]:text-[#0C100F] ${
            i > 0 ? "border-l border-l-[#26302D]" : ""
          }`}
        >
          {range}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  )
}
