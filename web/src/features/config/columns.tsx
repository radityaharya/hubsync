import { createColumnHelper } from "@tanstack/react-table"
import type { ConfigChannel, ConfigTable } from "@/api/schema"
import type { DataTableFeatures } from "@/components/common/DataTable"
import { Checkbox } from "@/components/ui/checkbox"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"

const tableHelper = createColumnHelper<DataTableFeatures, ConfigTable>()
const channelHelper = createColumnHelper<DataTableFeatures, ConfigChannel>()

export type TablePatch = Partial<Pick<ConfigTable, "channel" | "capture" | "sync">>
export type ChannelPatch = Partial<Pick<ConfigChannel, "priority" | "max_rows" | "reserved_workers">>

function changedTable(base: ConfigTable | undefined, row: ConfigTable): boolean {
  if (!base) return true
  return base.channel !== row.channel || base.capture !== row.capture || base.sync !== row.sync
}

export function configTableColumns({
  channelNames,
  baseTables,
  onUpdate,
}: {
  channelNames: string[]
  baseTables: ConfigTable[]
  onUpdate: (name: string, patch: TablePatch) => void
}) {
  return [
    tableHelper.accessor("name", {
      header: "table",
      cell: (info) => {
        const row = info.row.original
        const changed = changedTable(
          baseTables.find((t) => t.name === row.name),
          row,
        )
        return (
          <span
            className="block border-l-2 pl-1.5 font-mono"
            style={{ borderColor: changed ? "#8BF0C4" : "transparent" }}
          >
            {row.name}
          </span>
        )
      },
    }),
    tableHelper.accessor("channel", {
      header: "channel",
      cell: (info) => {
        const row = info.row.original
        return (
          <Select
            items={channelNames.map((c) => ({ label: c, value: c }))}
            value={row.channel}
            onValueChange={(value) => {
              if (typeof value === "string") onUpdate(row.name, { channel: value })
            }}
          >
            <SelectTrigger
              aria-label={`Channel for ${row.name}`}
              className="h-7 w-[130px] rounded-none border border-[#26302D] bg-[#0C100F] px-1.5 font-mono text-xs text-[#E8EEEC]"
            >
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {channelNames.map((c) => (
                <SelectItem key={c} value={c} className="font-mono text-xs">
                  {c}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        )
      },
    }),
    tableHelper.accessor("capture", {
      header: "capture",
      cell: (info) => {
        const row = info.row.original
        return (
          <ToggleGroup
            value={[row.capture]}
            onValueChange={(values: unknown[]) => {
              const next = values[0]
              if (next === "row" || next === "statement") onUpdate(row.name, { capture: next })
            }}
            aria-label={`Capture mode for ${row.name}`}
            spacing={0}
            className="flex w-fit flex-row gap-0 rounded-none border border-[#26302D] bg-transparent p-0"
          >
            <ToggleGroupItem
              value="row"
              className="h-[26px] rounded-none border-0 px-2.5 font-mono text-[11px] text-[#9AA6A2] hover:bg-[#141A18] hover:text-[#E8EEEC] data-[pressed]:bg-[#E8EEEC] data-[pressed]:text-[#0C100F]"
            >
              row
            </ToggleGroupItem>
            <ToggleGroupItem
              value="statement"
              className="h-[26px] rounded-none border-0 border-l border-l-[#26302D] px-2.5 font-mono text-[11px] text-[#9AA6A2] hover:bg-[#141A18] hover:text-[#E8EEEC] data-[pressed]:bg-[#E8EEEC] data-[pressed]:text-[#0C100F]"
            >
              statement
            </ToggleGroupItem>
          </ToggleGroup>
        )
      },
    }),
    tableHelper.accessor("sync", {
      header: "sync",
      cell: (info) => {
        const row = info.row.original
        return (
          <Checkbox
            aria-label={`Sync ${row.name}`}
            checked={row.sync}
            onCheckedChange={(checked) => onUpdate(row.name, { sync: checked === true })}
            className="data-[checked]:border-[#8BF0C4] data-[checked]:bg-[#8BF0C4] data-[checked]:text-[#062419]"
          />
        )
      },
    }),
    tableHelper.accessor("key", {
      header: "key",
      cell: (info) => {
        const key = info.getValue().join(", ")
        return (
          <span
            className="block max-w-[160px] truncate font-mono text-xs text-[#7F8B87]"
            title={key}
          >
            {key}
          </span>
        )
      },
      sortFn: (a, b) => a.original.key.join(",").localeCompare(b.original.key.join(",")),
    }),
  ]
}

export function configChannelColumns({
  baseChannels,
  tables,
  onUpdate,
}: {
  baseChannels: ConfigChannel[]
  tables: ConfigTable[]
  onUpdate: (name: string, patch: ChannelPatch) => void
}) {
  return [
    channelHelper.accessor("name", {
      header: "channel",
      cell: (info) => {
        const row = info.row.original
        const base = baseChannels.find((c) => c.name === row.name)
        const changed =
          !base || base.priority !== row.priority || base.max_rows !== row.max_rows || base.reserved_workers !== row.reserved_workers
        return (
          <span
            className="block border-l-2 pl-1.5 font-mono"
            style={{ borderColor: changed ? "#8BF0C4" : "transparent" }}
          >
            {row.name}
          </span>
        )
      },
    }),
    channelHelper.accessor("priority", {
      header: "priority",
      sortFn: "basic",
      cell: (info) => {
        const row = info.row.original
        return (
          <Input
            type="number"
            aria-label={`Priority for ${row.name}`}
            value={row.priority}
            onChange={(e) => {
              const parsed = Number.parseInt(e.target.value, 10)
              if (!Number.isNaN(parsed)) onUpdate(row.name, { priority: parsed })
            }}
            className="h-7 w-[72px] rounded-none border border-[#26302D] bg-[#0C100F] px-2 font-mono text-xs text-[#E8EEEC]"
          />
        )
      },
    }),
    channelHelper.accessor("max_rows", {
      header: "batch size, rows",
      sortFn: "basic",
      cell: (info) => {
        const row = info.row.original
        return (
          <Input
            type="number"
            step={5000}
            aria-label={`Batch size for ${row.name}`}
            value={row.max_rows}
            onChange={(e) => {
              const parsed = Number.parseInt(e.target.value, 10)
              if (!Number.isNaN(parsed)) onUpdate(row.name, { max_rows: parsed })
            }}
            className="h-7 w-[110px] rounded-none border border-[#26302D] bg-[#0C100F] px-2 font-mono text-xs text-[#E8EEEC]"
          />
        )
      },
    }),
    channelHelper.accessor("reserved_workers", {
      header: "reserved workers",
      sortFn: "basic",
      cell: (info) => {
        const row = info.row.original
        return (
          <div className="m inline-flex items-center border border-[#26302D] font-mono text-xs">
            <button
              type="button"
              aria-label={`Fewer workers for ${row.name}`}
              className="h-[26px] w-7 cursor-pointer border-0 bg-transparent text-[#E8EEEC] hover:bg-[#141A18]"
              onClick={() => onUpdate(row.name, { reserved_workers: Math.max(0, row.reserved_workers - 1) })}
            >
              −
            </button>
            <span className="w-8 border-x border-x-[#26302D] text-center leading-[26px]">
              {row.reserved_workers}
            </span>
            <button
              type="button"
              aria-label={`More workers for ${row.name}`}
              className="h-[26px] w-7 cursor-pointer border-0 bg-transparent text-[#E8EEEC] hover:bg-[#141A18]"
              onClick={() => onUpdate(row.name, { reserved_workers: row.reserved_workers + 1 })}
            >
              +
            </button>
          </div>
        )
      },
    }),
    channelHelper.display({
      id: "tables",
      header: "tables",
      cell: (info) => {
        const row = info.row.original
        const n = tables.filter((t) => t.channel === row.name && t.sync).length
        return (
          <span className="font-mono text-xs text-[#9AA6A2]">
            {n} {n === 1 ? "table" : "tables"}
          </span>
        )
      },
    }),
  ]
}
