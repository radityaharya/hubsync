import { useMemo, useState } from "react"
import { useNavigate, useSearch } from "@tanstack/react-router"
import { useConflictsQuery } from "@/api/queries"
import type { ColumnCompare, Range } from "@/api/schema"
import { DataTable } from "@/components/common/DataTable"
import { ErrorPanel } from "@/components/common/ErrorPanel"
import { PageSkeleton } from "@/components/common/Loading"
import { Panel, PanelHead } from "@/components/common/Panel"
import { RangeSwitcher } from "@/components/common/RangeSwitcher"
import { btnSmallOutline } from "@/components/common/ui"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { conflictColumns } from "./columns"
import { fmtInt } from "@/lib/format"
import { useDebouncedValue } from "@/components/common/useDebouncedValue"

const PAGE_LIMIT = 50

function FieldDiff({ fields }: { fields: ColumnCompare[] }) {
  return (
    <table className="tbl" style={{ minWidth: 520 }}>
      <thead>
        <tr>
          <th scope="col" style={{ width: "20%" }}>
            column
          </th>
          <th scope="col" style={{ width: "40%" }}>
            incoming
          </th>
          <th scope="col" style={{ width: "40%" }}>
            local
          </th>
        </tr>
      </thead>
      <tbody>
        {fields.map((f) => (
          <tr key={f.column}>
            <td className="font-mono">{f.column}</td>
            <td className="font-mono">{f.incoming}</td>
            <td className="font-mono" style={{ color: f.differs ? "#FBBF24" : undefined }}>
              {f.local_known ? f.local : <span className="not-collected">this spoke's row is not visible to the hub</span>}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}

function FilterSelect({
  value,
  onChange,
  options,
  allLabel,
  ariaLabel,
}: {
  value: string
  onChange: (value: string) => void
  options: string[]
  allLabel: string
  ariaLabel: string
}) {
  const merged = Array.from(new Set([...(value ? [value] : []), ...options]))
  const items = [{ value: "__all", label: allLabel }, ...merged.map((o) => ({ value: o, label: o }))]
  return (
    <Select
      items={items}
      value={value || "__all"}
      onValueChange={(next) => {
        if (typeof next === "string") onChange(next === "__all" ? "" : next)
      }}
    >
      <SelectTrigger aria-label={ariaLabel} className="h-[30px] w-[160px] rounded-none border border-[#26302D] bg-[#111615] px-2.5 font-mono text-xs text-[#E8EEEC]">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        {items.map((item) => (
          <SelectItem key={item.value} value={item.value} className="font-mono text-xs">
            {item.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  )
}

export default function ConflictsPage() {
  const search = useSearch({ from: "/conflicts" })
  const navigate = useNavigate()
  const [expandedId, setExpandedId] = useState<number | null>(null)
  const debouncedTable = useDebouncedValue(search.table, 250)
  const debouncedOrigin = useDebouncedValue(search.origin, 250)
  const query = useConflictsQuery({
    table: debouncedTable,
    origin: debouncedOrigin,
    range: search.range,
    limit: PAGE_LIMIT,
  })
  const rows = useMemo(() => query.data?.pages.flatMap((p) => p.rows) ?? [], [query.data])
  const total = query.data?.pages[0]?.total_in_range ?? 0
  const columns = useMemo(
    () => conflictColumns(expandedId, (id) => setExpandedId((prev) => (prev === id ? null : id))),
    [expandedId],
  )

  if (query.isPending) return <PageSkeleton />
  if (query.isError) {
    return (
      <ErrorPanel
        title="Could not load Conflicts"
        error={query.error}
        onRetry={() => {
          void query.refetch()
        }}
      />
    )
  }

  const tables = Array.from(new Set(rows.map((r) => r.table))).sort()
  const origins = Array.from(new Set(rows.map((r) => r.origin))).sort()
  const expanded = rows.find((r) => r.id === expandedId)

  const setSearch = (patch: Partial<{ table: string; origin: string; range: Range }>) => {
    if (patch.table !== undefined || patch.origin !== undefined || patch.range !== undefined) setExpandedId(null)
    void navigate({ to: "/conflicts", search: { ...search, ...patch }, replace: true })
  }

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Conflicts</h1>
        <span className="lbl">
          {fmtInt(total)} conflicts in range ({search.range})
        </span>
        <div className="ml-auto flex flex-wrap items-center gap-2 max-[900px]:ml-0">
          <FilterSelect
            ariaLabel="Filter by table"
            allLabel="all tables"
            value={search.table}
            options={tables}
            onChange={(value) => setSearch({ table: value })}
          />
          <FilterSelect
            ariaLabel="Filter by origin"
            allLabel="all origins"
            value={search.origin}
            options={origins}
            onChange={(value) => setSearch({ origin: value })}
          />
          <RangeSwitcher value={search.range} onChange={(range) => setSearch({ range })} />
        </div>
      </header>

      <Panel>
        <PanelHead title="conflict log" right={`keyset paging, ${PAGE_LIMIT} per page`} />
        <DataTable
          columns={columns}
          data={rows}
          getRowId={(row) => String(row.id)}
          onRowClick={(row) => setExpandedId((prev) => (prev === row.id ? null : row.id))}
          minWidth="860px"
          emptyLabel="No conflicts match these filters"
          expandedRow={
            expanded
              ? {
                  id: String(expanded.id),
                  content: (
                    <div className="flex flex-col gap-2 px-3.5 py-3">
                      <div className="lbl">
                        conflict {expanded.id} · {expanded.table} · origin {expanded.origin} · {expanded.decision}
                      </div>
                      <div className="overflow-x-auto">
                        <FieldDiff fields={expanded.fields} />
                      </div>
                    </div>
                  ),
                }
              : null
          }
        />
        <div className="lbl flex items-center justify-between gap-2 border-t border-[#18201E] px-3.5 py-2">
          <span>
            showing {fmtInt(rows.length)} of {fmtInt(total)} in range
            {query.data?.pages[query.data.pages.length - 1]?.next_before ? ` · before ${query.data.pages[query.data.pages.length - 1].next_before}` : ""}
          </span>
          {query.hasNextPage && (
            <button
              type="button"
              className={`cursor-pointer border bg-transparent ${btnSmallOutline}`}
              disabled={query.isFetchingNextPage}
              onClick={() => {
                void query.fetchNextPage()
              }}
            >
              {query.isFetchingNextPage ? "Loading…" : "Load more"}
            </button>
          )}
        </div>
      </Panel>
    </div>
  )
}
