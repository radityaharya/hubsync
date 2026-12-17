import { useEffect, useMemo, useRef, useState } from "react"
import { useNavigate, useSearch } from "@tanstack/react-router"
import { useSpokesQuery } from "@/api/queries"
import type { Bucket, ConfigRollout, Fleet } from "@/api/schema"
import { DataTable } from "@/components/common/DataTable"
import { PageSkeleton } from "@/components/common/Loading"
import { ErrorPanel } from "@/components/common/ErrorPanel"
import { NullValue } from "@/components/common/NullValue"
import { Panel, PanelHead } from "@/components/common/Panel"
import { btnSmallOutline } from "@/components/common/ui"
import { Input } from "@/components/ui/input"
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { AddSpokePanel } from "./AddSpokePanel"
import { spokeColumns } from "./columns"
import { fmtAgo, fmtInt } from "@/lib/format"

const PAGE_SIZE = 50

function FleetCard({
  label,
  right,
  buckets,
  healthyColor,
  warnColor,
  latestLabel,
  warnText,
}: {
  label: string
  right: React.ReactNode
  buckets: Bucket[]
  healthyColor: string
  warnColor: string
  latestLabel?: string
  warnText?: (count: number) => string
}) {
  const latest = latestLabel ?? buckets[0]?.label
  const warnCount = buckets.filter((b) => b.label !== latest).reduce((a, b) => a + b.count, 0)
  const total = buckets.reduce((a, b) => a + b.count, 0)
  return (
    <section className="panel p-3.5" style={{ gridColumn: "span 4" }}>
      <div className="flex justify-between gap-2">
        <span className="lbl">{label}</span>
        {warnText ? (
          warnCount > 0 ? (
            <span className="lbl" style={{ color: warnColor }}>
              {warnText(warnCount)}
            </span>
          ) : (
            <span className="lbl">all current</span>
          )
        ) : (
          right
        )}
      </div>
      <div className="mt-3 mb-2 flex h-2.5 gap-0.5">
        {total === 0 ? (
          <span className="flex-1 bg-[#3A4642]" />
        ) : (
          buckets.map((bucket) => (
            <span
              key={bucket.label}
              style={{
                width: `${(bucket.count / total) * 100}%`,
                background: bucket.label === latest ? healthyColor : warnColor,
              }}
              title={`${bucket.label}: ${bucket.count}`}
            />
          ))
        )}
      </div>
      <div className="m flex justify-between gap-2 font-mono text-xs text-[#9AA6A2]">
        {buckets.length === 0 ? (
          <span>not collected</span>
        ) : (
          buckets.map((bucket) => (
            <span key={bucket.label}>
              {bucket.label}{" "}
              <span style={{ color: bucket.label === latest ? "#E8EEEC" : warnColor }}>
                {fmtInt(bucket.count)}
              </span>
            </span>
          ))
        )}
      </div>
    </section>
  )
}

function ConfigRolloutCard({ rollout }: { rollout: ConfigRollout }) {
  const total = (rollout.applied ?? 0) + rollout.waiting
  const appliedPct = rollout.applied !== null && total > 0 ? (rollout.applied / total) * 100 : 0
  return (
    <section className="panel p-3.5" style={{ gridColumn: "span 4" }}>
      <div className="flex justify-between gap-2">
        <span className="lbl">config v{rollout.version} rollout</span>
        <span className="lbl">
          {rollout.applied_at ? `applied ${fmtAgo(rollout.applied_at)}` : <NullValue />}
        </span>
      </div>
      <div className="mt-3 mb-2 flex h-2.5 gap-0.5">
        {appliedPct > 0 && <span style={{ width: `${appliedPct}%`, background: "#2C5244" }} />}
        <span className="flex-1 bg-[#3A4642]" />
      </div>
      <div className="m flex justify-between gap-2 font-mono text-xs text-[#9AA6A2]">
        <span>
          on v{rollout.version}{" "}
          {rollout.applied === null ? (
            <NullValue />
          ) : (
            <span className="text-[#E8EEEC]">{fmtInt(rollout.applied)}</span>
          )}
        </span>
        <span>
          waiting <span className="text-[#E8EEEC]">{fmtInt(rollout.waiting)}</span>
          <span className="text-[#7F8B87]"> (offline)</span>
        </span>
      </div>
    </section>
  )
}

export default function SpokesPage() {
  const search = useSearch({ from: "/spokes" })
  const navigate = useNavigate()
  const [addOpen, setAddOpen] = useState(false)
  const searchRef = useRef<HTMLInputElement>(null)
  const query = useSpokesQuery({
    filter: search.filter,
    q: search.q,
    zone: search.zone,
    limit: PAGE_SIZE,
    offset: search.offset,
  })

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "/") return
      const target = event.target
      if (target instanceof HTMLElement && ["INPUT", "TEXTAREA", "SELECT"].includes(target.tagName)) return
      if (target instanceof HTMLElement && target.isContentEditable) return
      event.preventDefault()
      searchRef.current?.focus()
    }
    window.addEventListener("keydown", onKeyDown)
    return () => window.removeEventListener("keydown", onKeyDown)
  }, [])

  const fleet = query.data?.fleet
  const columns = useMemo(
    () => spokeColumns(fleet?.latest_agent, fleet?.latest_schema),
    [fleet?.latest_agent, fleet?.latest_schema],
  )

  if (query.isPending) return <PageSkeleton />
  if (query.isError) {
    return (
      <ErrorPanel
        title="Could not load Spokes"
        error={query.error}
        onRetry={() => {
          void query.refetch()
        }}
      />
    )
  }

  const data = query.data
  const counts = data.counts
  const allCount = counts.all ?? 0
  const disconnectedCount = counts.disconnected ?? 0
  const connected = Math.max(0, allCount - disconnectedCount)
  type LocalFilter = "all" | "failing" | "behind" | "disconnected" | "old_agent"
  const filterTabs: Array<{ key: LocalFilter; label: string; color?: string }> = [
    { key: "all", label: "all" },
    { key: "failing", label: "failing", color: "#FF9B9B" },
    { key: "behind", label: "behind", color: "#FBBF24" },
    { key: "disconnected", label: "disconnected" },
    { key: "old_agent", label: "old agent" },
  ]
  const nextId = `spoke-${String(allCount + 1).padStart(3, "0")}`
  const start = data.rows.length > 0 ? search.offset + 1 : 0
  const end = search.offset + data.rows.length
  const fleetData: Fleet = data.fleet

  const updateSearch = (patch: Partial<{ filter: LocalFilter; q: string; offset: number }>) => {
    void navigate({
      to: "/spokes",
      search: { ...search, ...patch },
      replace: true,
    })
  }

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Spokes</h1>
        <span className="lbl">
          {fmtInt(allCount)} registered, {fmtInt(connected)} connected
        </span>
        <label className="ml-auto flex h-[30px] min-w-[240px] items-center gap-2 border border-[#26302D] bg-[#111615] px-2.5 font-mono text-xs max-[900px]:ml-0">
          <span className="sr-only">Filter spokes</span>
          <span className="text-[#7F8B87]" aria-hidden="true">
            /
          </span>
          <Input
            ref={searchRef}
            value={search.q}
            onChange={(e) => updateSearch({ q: e.target.value, offset: 0 })}
            placeholder="spoke id, zone or tag"
            className="h-auto flex-1 border-0 bg-transparent p-0 font-mono text-xs text-[#E8EEEC] shadow-none placeholder:text-[#7F8B87] focus-visible:border-0 focus-visible:ring-0 dark:bg-transparent"
            aria-label="Filter spokes"
          />
        </label>
        <button
          type="button"
          className="h-8 cursor-pointer border-0 bg-[#8BF0C4] px-3.5 text-sm font-medium text-[#062419]"
          onClick={() => setAddOpen(true)}
        >
          Add spoke
        </button>
      </header>

      <div className="grid12">
        <FleetCard
          label="agent version"
          right={null}
          buckets={fleetData.agent_versions}
          healthyColor="#2C5244"
          warnColor="#FBBF24"
          latestLabel={fleetData.latest_agent}
          warnText={(n) => `${n} behind`}
        />
        <FleetCard
          label="schema version"
          right={null}
          buckets={fleetData.schema_versions}
          healthyColor="#2C5244"
          warnColor="#FF6B6B"
          latestLabel={`v${fleetData.latest_schema}`}
          warnText={(n) => `${n} missing v${fleetData.latest_schema}`}
        />
        <ConfigRolloutCard rollout={fleetData.config} />
      </div>

      <Panel>
        <PanelHead
          right="sorted by lag, worst first"
          className="min-h-[44px] flex-wrap py-1.5"
        >
          <div role="group" aria-label="Filter by state" className="m flex border border-[#26302D] font-mono text-xs">
            {filterTabs.map((tab, i) => {
              const active = search.filter === tab.key
              return (
                <button
                  key={tab.key}
                  type="button"
                  aria-pressed={active}
                  onClick={() => updateSearch({ filter: tab.key, offset: 0 })}
                  className="h-7 cursor-pointer border-0 px-2.5"
                  style={{
                    background: active ? "#E8EEEC" : "transparent",
                    color: active ? "#0C100F" : "#9AA6A2",
                    borderLeft: i > 0 ? "1px solid #26302D" : undefined,
                  }}
                >
                  {tab.label}{" "}
                  <span style={{ color: active ? "#0C100F" : tab.color }}>{fmtInt(counts[tab.key] ?? 0)}</span>
                </button>
              )
            })}
          </div>
          <span className="lbl">sorted by lag, worst first</span>
        </PanelHead>
        <DataTable
          columns={columns}
          data={data.rows}
          getRowId={(row) => row.id}
          onRowClick={(row) => {
            void navigate({ to: "/spokes/$spokeId", params: { spokeId: row.id } })
          }}
          initialSorting={[{ id: "lag_seconds", desc: true }]}
          minWidth="600px"
          emptyLabel="No spokes match this filter"
        />
        <div className="lbl flex items-center justify-between gap-2 border-t border-[#18201E] px-3.5 py-2">
          <span>
            showing {data.rows.length > 0 ? `${fmtInt(start)}–${fmtInt(end)}` : "0"} of {fmtInt(data.total)}
          </span>
          {data.total > PAGE_SIZE && (
            <span className="flex gap-1.5">
              <button
                type="button"
                className={`cursor-pointer border bg-transparent ${btnSmallOutline}`}
                disabled={search.offset <= 0}
                onClick={() => updateSearch({ offset: Math.max(0, search.offset - PAGE_SIZE) })}
              >
                Previous
              </button>
              <button
                type="button"
                className={`cursor-pointer border bg-transparent ${btnSmallOutline}`}
                disabled={search.offset + PAGE_SIZE >= data.total}
                onClick={() => updateSearch({ offset: search.offset + PAGE_SIZE })}
              >
                Next
              </button>
            </span>
          )}
        </div>
      </Panel>

      <Sheet open={addOpen} onOpenChange={setAddOpen}>
        <SheetContent
          side="right"
          className="w-full rounded-none border-l border-[#1E2624] bg-[#111615] p-0 text-[#E8EEEC] sm:max-w-[420px]"
        >
          <SheetHeader className="panel-head m-0 flex-row items-center justify-between gap-2 border-b border-[#1E2624] px-3.5 py-0">
            <SheetTitle className="lbl font-normal">add a spoke</SheetTitle>
            <SheetDescription className="sr-only">
              Identify a new spoke, then create its token and install command.
            </SheetDescription>
          </SheetHeader>
          {addOpen && <AddSpokePanel nextId={nextId} zones={data.zones} onClose={() => setAddOpen(false)} />}
        </SheetContent>
      </Sheet>
    </div>
  )
}
