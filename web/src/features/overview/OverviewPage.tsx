import { useMemo, useState } from "react"
import { Link, useNavigate, useSearch } from "@tanstack/react-router"
import { toast } from "sonner"
import { useOverviewQuery } from "@/api/queries"
import { useRetryBatchMutation, useSkipBatchMutation } from "@/api/mutations"
import type { FailingItem, Range } from "@/api/schema"
import { DataTable } from "@/components/common/DataTable"
import { EmptyState, PageSkeleton } from "@/components/common/Loading"
import { ErrorPanel, errorMessage } from "@/components/common/ErrorPanel"
import { NullValue } from "@/components/common/NullValue"
import { Panel, PanelHead } from "@/components/common/Panel"
import { RangeSwitcher } from "@/components/common/RangeSwitcher"
import { TileSparkline } from "@/components/common/Sparkline"
import { ConfirmDialog } from "@/components/common/ConfirmDialog"
import { btnSmallDanger, btnSmallOutline } from "@/components/common/ui"
import { OverviewLagChart } from "@/components/charts/OverviewLagChart"
import { RateBarsChart } from "@/components/charts/RateBarsChart"
import { furthestBehindColumns } from "./columns"
import { TopologyGraph } from "./TopologyGraph"
import { useNow } from "@/components/common/useNow"
import { fmtClock, fmtCompactParts, fmtDateTime, fmtDuration, fmtDurationParts, fmtInt, fmtMinutes, fmtMultiplier, fmtBytes } from "@/lib/format"

const RANGE_SECONDS: Record<Range, number> = { "1h": 3600, "6h": 6 * 3600, "24h": 86400, "7d": 7 * 86400 }

export default function OverviewPage() {
  const { range } = useSearch({ from: "/overview" })
  const navigate = useNavigate()
  const overview = useOverviewQuery(range)
  const nowMs = useNow()
  const retryBatch = useRetryBatchMutation()
  const skipBatch = useSkipBatchMutation()
  const [skipTarget, setSkipTarget] = useState<FailingItem | null>(null)
  const columns = useMemo(() => furthestBehindColumns(), [])

  if (overview.isPending) return <PageSkeleton />
  if (overview.isError) {
    return (
      <ErrorPanel
        title="Could not load Overview"
        error={overview.error}
        onRetry={() => {
          void overview.refetch()
        }}
      />
    )
  }

  const data = overview.data
  const { tiles, lag, banner, rates, hub } = data
  const now = data.generated_at
  const updatedSeconds = Math.max(0, Math.round((nowMs - now.getTime()) / 1000))

  const failingSince = tiles.failing_since
  const oldestFailingSeconds = failingSince ? Math.max(0, (now.getTime() - failingSince.getTime()) / 1000) : null
  const failSeries = tiles.failing_series.map((p) => p.v)
  const failDelta =
    tiles.failing_series.length >= 2 ? Math.round(failSeries[failSeries.length - 1] - failSeries[0]) : null
  const rangeStart = new Date(now.getTime() - RANGE_SECONDS[range] * 1000)
  const historyNote =
    lag.history_since === null
      ? "not collected"
      : lag.history_since.getTime() > rangeStart.getTime()
        ? `history since ${fmtDateTime(lag.history_since)}`
        : null

  const goSpoke = (id: string) => {
    void navigate({ to: "/spokes/$spokeId", params: { spokeId: id } })
  }

  const copyMigrationCommand = async () => {
    const command = "hubsync admin migrate up"
    try {
      await navigator.clipboard.writeText(command)
      toast.success("Migration command copied", { description: command })
    } catch {
      toast.error("Could not copy to the clipboard", { description: command })
    }
  }

  const handleAction = (item: FailingItem, action: string) => {
    if (action === "retry") {
      if (!item.batch_id) return
      retryBatch.mutate(item.batch_id, {
        onSuccess: () => toast.success("Retry queued"),
        onError: (err) => toast.error(errorMessage(err)),
      })
      return
    }
    if (action === "skip") {
      if (!item.batch_id) return
      setSkipTarget(item)
      return
    }
    if (action === "open") {
      const first = item.spokes[0]
      if (first) goSpoke(first)
      return
    }
    if (action === "copy_migration") {
      void copyMigrationCommand()
      return
    }
    if (action === "show") {
      const filter = item.kind === "offline" ? "disconnected" : item.kind === "apply_failed" || item.kind === "blocked" ? "failing" : "all"
      void navigate({ to: "/spokes", search: { filter, q: "", zone: "", offset: 0 } })
    }
  }

  const actionLabel = (item: FailingItem, action: string): string | null => {
    switch (action) {
      case "retry":
        return "Retry"
      case "skip":
        return "Skip change"
      case "open":
        return "Open"
      case "copy_migration":
        return "Copy migration command"
      case "show":
        return `Show ${item.spokes.length} spokes`
      default:
        return null
    }
  }

  const lagP99Parts = tiles.lag_p99_seconds !== null ? fmtDurationParts(tiles.lag_p99_seconds) : null
  const lagMedian = tiles.lag_median_seconds
  const waitingParts = fmtCompactParts(tiles.changes_waiting)
  const oldestParts = fmtDurationParts(tiles.oldest_unsynced.seconds)
  const peakPoints = rates.in.length > 0 ? rates.in : []
  const outPoints = rates.out.length > 0 ? rates.out : []

  const healthRows: Array<{ name: string; value: React.ReactNode; pct: number; color: string; valueColor: string }> = [
    {
      name: "apply workers busy",
      value: `${hub.apply_workers_busy} of ${hub.apply_workers_total}`,
      pct: hub.apply_workers_total > 0 ? (hub.apply_workers_busy / hub.apply_workers_total) * 100 : 0,
      color: hub.apply_workers_total > 0 && hub.apply_workers_busy / hub.apply_workers_total >= 0.8 ? "#FBBF24" : "#2C5244",
      valueColor: hub.apply_workers_total > 0 && hub.apply_workers_busy / hub.apply_workers_total >= 0.8 ? "#FBBF24" : "#E8EEEC",
    },
    {
      name: "standby lag behind",
      value: hub.standby_lag_seconds === null ? <NullValue /> : fmtDuration(hub.standby_lag_seconds),
      pct: hub.standby_lag_seconds === null ? 0 : Math.min(100, hub.standby_lag_seconds * 10),
      color: "#2C5244",
      valueColor: "#E8EEEC",
    },
    {
      name: "db connections",
      value: `${hub.db_connections} of ${hub.db_max_connections}`,
      pct: hub.db_max_connections > 0 ? (hub.db_connections / hub.db_max_connections) * 100 : 0,
      color: "#2C5244",
      valueColor: "#E8EEEC",
    },
    {
      name: "disk used",
      value:
        hub.disk_used_bytes === null || hub.disk_total_bytes === null ? (
          <NullValue />
        ) : (
          `${fmtBytes(hub.disk_used_bytes)} of ${fmtBytes(hub.disk_total_bytes)}${
            hub.disk_growth_bytes_per_day !== null ? `, +${fmtBytes(hub.disk_growth_bytes_per_day)}/day` : ""
          }`
        ),
      pct: hub.disk_used_bytes !== null && hub.disk_total_bytes ? (hub.disk_used_bytes / hub.disk_total_bytes) * 100 : 0,
      color: "#2C5244",
      valueColor: "#E8EEEC",
    },
    {
      name: "change log on hub",
      value: `${fmtBytes(hub.outbox_bytes)}, ${hub.outbox_days_kept} days kept`,
      pct: 22,
      color: "#2C5244",
      valueColor: "#E8EEEC",
    },
  ]

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Overview</h1>
        <span className="lbl">updated {updatedSeconds}s ago</span>
        <button
          type="button"
          onClick={() => window.dispatchEvent(new CustomEvent("hs:open-spoke-command"))}
          className="ml-auto flex h-[30px] min-w-[220px] cursor-pointer items-center justify-between gap-4 border border-[#26302D] bg-[#111615] px-2.5 font-mono text-xs text-[#7F8B87] max-[900px]:ml-0"
        >
          <span>Find a spoke</span>
          <span className="border border-[#3A4642] px-1.5 text-[#9AA6A2]">ctrl k</span>
        </button>
        <RangeSwitcher
          value={range}
          onChange={(next) => {
            void navigate({ to: "/overview", search: { range: next } })
          }}
        />
        <Link
          to="/spokes"
          search={{ filter: "all", q: "", zone: "", offset: 0 }}
          className="inline-flex h-8 items-center bg-[#8BF0C4] px-3.5 text-sm font-medium text-[#062419] no-underline hover:no-underline"
        >
          Add spoke
        </Link>
      </header>

      <div
        role="status"
        className="flex flex-wrap items-center gap-x-3.5 gap-y-2 border px-4 py-3"
        style={{
          background: banner.level === "error" ? "#1E1214" : banner.level === "warn" ? "#1C1B12" : "#13261E",
          borderColor: banner.level === "error" ? "#5A2A2E" : banner.level === "warn" ? "#6B5A2A" : "#2C5244",
        }}
      >
        <span
          aria-hidden="true"
          className="h-2.5 w-2.5 shrink-0"
          style={{ background: banner.level === "error" ? "#FF6B6B" : banner.level === "warn" ? "#FBBF24" : "#8BF0C4" }}
        />
        <span className="text-base font-medium">{banner.title}</span>
        <span className="text-sm text-[#C9D2CF]">{banner.detail}</span>
        <Link
          to="/spokes"
          search={{
            filter: banner.failing > 0 ? "failing" : "all",
            q: "",
            zone: "",
            offset: 0,
          }}
          className="ml-auto inline-flex h-[30px] items-center border px-3 text-[13px] no-underline hover:no-underline"
          style={{
            borderColor: banner.level === "error" ? "#FF6B6B" : banner.level === "warn" ? "#FBBF24" : "#8BF0C4",
            color: banner.level === "error" ? "#FF9B9B" : banner.level === "warn" ? "#FBBF24" : "#8BF0C4",
          }}
        >
          {banner.failing > 0 ? "Review failing spokes" : "Review spokes"}
        </Link>
      </div>

      <div className="grid12">
        <section className="panel p-3.5" style={{ gridColumn: "span 3" }}>
          <div className="flex justify-between gap-2">
            <span className="lbl">failing spokes</span>
            {failDelta !== null && tiles.failing_series.length > 1 && (
              <span className="lbl" style={{ color: "#FF9B9B" }}>
                {failDelta >= 0 ? "+" : ""}
                {failDelta} since {fmtClock(new Date(tiles.failing_series[0].t * 1000))}
              </span>
            )}
          </div>
          <div className="mt-2 flex items-end justify-between gap-2.5">
            <div className="font-mono text-[36px] leading-none font-medium tracking-[-0.03em] text-[#FF6B6B]">
              {tiles.failing}
            </div>
            <TileSparkline
              values={failSeries}
              stroke="#FF6B6B"
              label={`Failing spokes trend, currently ${tiles.failing}`}
            />
          </div>
          <div className="lbl mt-2 text-[#9AA6A2]">
            {oldestFailingSeconds !== null ? `oldest failing for ${fmtMinutes(oldestFailingSeconds)}` : "no failing spokes"}
          </div>
        </section>

        <section className="panel p-3.5" style={{ gridColumn: "span 3" }}>
          <div className="flex justify-between gap-2">
            <span className="lbl">behind {fmtDuration(tiles.lag_target_seconds)} target</span>
          </div>
          <div className="mt-2 flex items-end justify-between gap-2.5">
            <div className="font-mono text-[36px] leading-none font-medium tracking-[-0.03em] text-[#FBBF24]">
              {tiles.behind}{" "}
              <span className="text-sm tracking-normal text-[#9AA6A2]">spokes</span>
            </div>
            <TileSparkline
              values={tiles.behind_series.map((p) => p.v)}
              stroke="#FBBF24"
              label={`Spokes behind target trend, currently ${tiles.behind}`}
            />
          </div>
          <div className="lbl mt-2 text-[#9AA6A2]">
            {tiles.worst_behind_spoke ? (
              <>
                worst{" "}
                <Link to="/spokes/$spokeId" params={{ spokeId: tiles.worst_behind_spoke }} className="font-mono">
                  {tiles.worst_behind_spoke}
                </Link>{" "}
                at {fmtDuration(tiles.worst_behind_seconds)}
              </>
            ) : (
              "no spokes behind"
            )}
          </div>
        </section>

        <section className="panel p-3.5" style={{ gridColumn: "span 2" }}>
          <div className="lbl">oldest change not on hub</div>
          <div className="mt-2 font-mono text-[36px] leading-none font-medium tracking-[-0.03em]">
            {oldestParts.value}
            {oldestParts.unit && <span className="text-[#75827D]">{oldestParts.unit}</span>}
          </div>
          <div className="lbl mt-2 text-[#9AA6A2]">
            on{" "}
            <Link to="/spokes/$spokeId" params={{ spokeId: tiles.oldest_unsynced.spoke }} className="font-mono">
              {tiles.oldest_unsynced.spoke}
            </Link>
            {tiles.oldest_unsynced.offline ? ", offline" : ""}
          </div>
        </section>

        <section className="panel p-3.5" style={{ gridColumn: "span 2" }}>
          <div className="lbl">lag p99, all spokes</div>
          <div className="mt-2 font-mono text-[36px] leading-none font-medium tracking-[-0.03em]">
            {lagP99Parts ? (
              <>
                {lagP99Parts.value}
                <span className="text-[#75827D]">{lagP99Parts.unit}</span>
              </>
            ) : (
              <NullValue />
            )}
          </div>
          <div className="lbl mt-2 text-[#9AA6A2]">
            median {lagMedian !== null ? fmtDuration(lagMedian) : <NullValue />}
          </div>
        </section>

        <section className="panel p-3.5" style={{ gridColumn: "span 2" }}>
          <div className="lbl">changes waiting</div>
          <div className="mt-2 font-mono text-[36px] leading-none font-medium tracking-[-0.03em]">
            {waitingParts.value}
            <span className="text-[#75827D]">{waitingParts.unit}</span>
          </div>
          <div className="lbl mt-2 text-[#9AA6A2]">
            {tiles.share_to_hub === null ? (
              <>
                headed to hub <NullValue />
              </>
            ) : (
              `${Math.round(tiles.share_to_hub * 100)}% headed to hub`
            )}
          </div>
        </section>

        <Panel className="col-span-8" style={{ gridColumn: "span 8" }}>
          <PanelHead
            title="replication lag, all spokes"
            right={
              <>
                <span className="inline-flex items-center gap-1.5">
                  <span className="inline-block h-0.5 w-3 bg-[#8BF0C4]" />
                  median
                </span>
                <span className="inline-flex items-center gap-1.5">
                  <span className="inline-block h-0.5 w-3 bg-[#E8EEEC]" />
                  p99
                </span>
                <span className="inline-flex items-center gap-1.5">
                  <span className="inline-block w-3 border-t border-dashed border-[#FF6B6B]" />
                  target {fmtDuration(tiles.lag_target_seconds)}
                </span>
              </>
            }
          />
          <div className="px-4 pt-3.5 pb-3">
            {historyNote && (
              <div className="lbl mb-2" data-testid="history-note">
                {historyNote === "not collected" ? <NullValue /> : historyNote}
              </div>
            )}
            {lag.median.length === 0 && lag.p99.length === 0 ? (
              <EmptyState title="No lag history yet" detail="The hub keeps history in memory; it starts fresh after a restart." />
            ) : (
              <OverviewLagChart
                median={lag.median}
                p99={lag.p99}
                annotations={lag.annotations}
                target={tiles.lag_target_seconds}
              />
            )}
          </div>
        </Panel>

        <Panel className="col-span-4" style={{ gridColumn: "span 4" }}>
          <PanelHead
            title="failing now"
            right={
              <Link to="/errors" className="lbl text-[#8BF0C4]">
                all errors
              </Link>
            }
          />
          {data.failing.length === 0 ? (
            <EmptyState title="Nothing is failing" detail="All spokes are applying changes." />
          ) : (
            <div className="px-3.5 pt-0.5 pb-1.5">
              {data.failed_batches_truncated && (
                <div className="border-b border-[#1A2220] py-2 font-mono text-[11px] text-[#FBBF24]">
                  Only the newest 1,000 failed batches are grouped; older failures and uncovered spokes are not listed.
                </div>
              )}
              {data.failing.map((item, idx) => {
                const elapsed = Math.max(0, (now.getTime() - item.since.getTime()) / 1000)
                return (
                  <div
                    key={`${item.title}-${idx}`}
                    className={`py-2.5 ${idx < data.failing.length - 1 ? "border-b border-[#1A2220]" : ""}`}
                  >
                    <div className="flex justify-between gap-2.5">
                      <span className="text-sm">
                        {item.spokes.length === 1 ? (
                          <Link
                            to="/spokes/$spokeId"
                            params={{ spokeId: item.spokes[0] }}
                            className="text-[#E8EEEC] hover:underline"
                          >
                            {item.title}
                          </Link>
                        ) : (
                          item.title
                        )}
                      </span>
                      <span className="m font-mono text-xs text-[#9AA6A2]">{fmtDuration(elapsed)}</span>
                    </div>
                    <div className="mt-1 font-mono text-[11px] text-[#7F8B87]">{item.detail}</div>
                    {item.actions.length > 0 && (
                      <div className="mt-2 flex flex-wrap gap-1.5">
                        {item.actions.map((action) => {
                          const label = actionLabel(item, action)
                          if (!label) return null
                          return (
                            <button
                              key={action}
                              type="button"
                              className={`cursor-pointer border bg-transparent font-normal ${
                                action === "skip" ? btnSmallDanger : btnSmallOutline
                              }`}
                              onClick={() => handleAction(item, action)}
                              disabled={
                                (action === "retry" || action === "skip") &&
                                (!item.batch_id || retryBatch.isPending || skipBatch.isPending)
                              }
                            >
                              {label}
                            </button>
                          )
                        })}
                      </div>
                    )}
                  </div>
                )
              })}
            </div>
          )}
        </Panel>

        <Panel className="col-span-5" style={{ gridColumn: "span 5" }}>
          <PanelHead title="topology: distance = lag, sector = group" right="click a spoke to open it" />
          <TopologyGraph spokes={data.topology} counts={data.topology_counts} onOpen={goSpoke} />
        </Panel>

        <Panel className="col-span-7" style={{ gridColumn: "span 7" }}>
          <PanelHead
            title="changes per second at the hub"
            right={
              rates.fan_out === null ? (
                <>
                  fan-out <NullValue />
                </>
              ) : (
                `fan-out ${fmtMultiplier(rates.fan_out)} copies per change`
              )
            }
          />
          <div className="grid flex-1 grid-cols-2 gap-px bg-[#1E2624] max-[900px]:grid-cols-1">
            <div className="bg-[#111615] px-4 pt-3.5 pb-3">
              <div className="flex items-baseline justify-between">
                <span className="lbl">coming in from spokes</span>
                <span className="font-mono text-lg">
                  {fmtInt(rates.in_per_second)}
                  <span className="text-xs text-[#75827D]"> /s</span>
                </span>
              </div>
              <div className="mt-3">
                {peakPoints.length ? (
                  <RateBarsChart points={peakPoints} color="#2F5F4E" label="coming in from spokes" height={230} />
                ) : (
                  <EmptyState title="No rate history yet" />
                )}
              </div>
              <div className="m flex justify-between pt-1.5 font-mono text-[11px] text-[#7F8B87]">
                <span>{peakPoints[0] ? fmtClock(new Date(peakPoints[0].t * 1000)) : "—"}</span>
                <span>peak {fmtInt(rates.peak_in)}/s</span>
                <span>now</span>
              </div>
            </div>
            <div className="bg-[#111615] px-4 pt-3.5 pb-3">
              <div className="flex items-baseline justify-between">
                <span className="lbl">going out to spokes</span>
                <span className="font-mono text-lg">
                  {fmtInt(rates.out_per_second)}
                  <span className="text-xs text-[#75827D]"> /s</span>
                </span>
              </div>
              <div className="mt-3">
                {outPoints.length ? (
                  <RateBarsChart points={outPoints} color="#2F5F4E" label="going out to spokes" height={230} />
                ) : (
                  <EmptyState title="No rate history yet" />
                )}
              </div>
              <div className="m flex justify-between pt-1.5 font-mono text-[11px] text-[#7F8B87]">
                <span>{outPoints[0] ? fmtClock(new Date(outPoints[0].t * 1000)) : "—"}</span>
                <span>peak {fmtInt(rates.peak_out)}/s</span>
                <span>now</span>
              </div>
            </div>
          </div>
          <div className="m grid grid-cols-3 gap-px border-t border-[#1E2624] bg-[#1E2624] font-mono text-xs max-[900px]:grid-cols-1">
            <div className="bg-[#111615] px-4 py-2.5">
              <div className="lbl">hub apply now</div>
              <div className="mt-1">
                {rates.apply_rows_per_second === null ? (
                  <NullValue />
                ) : (
                  `${fmtInt(rates.apply_rows_per_second)} rows/s`
                )}
              </div>
            </div>
            <div className="bg-[#111615] px-4 py-2.5">
              <div className="lbl">retries absorbed</div>
              <div className="mt-1">{fmtInt(rates.duplicate_batches)} duplicate batches</div>
            </div>
            <div className="bg-[#111615] px-4 py-2.5">
              <div className="lbl">conflicts resolved</div>
              <div className="mt-1">
                {fmtInt(rates.conflicts_resolved)} in {range}
              </div>
            </div>
          </div>
        </Panel>

        <Panel className="col-span-7" style={{ gridColumn: "span 7" }}>
          <PanelHead
            title="furthest behind"
            right={
              <Link to="/spokes" search={{ filter: "all", q: "", zone: "", offset: 0 }} className="lbl text-[#8BF0C4]">
                all spokes
              </Link>
            }
          />
          <DataTable
            columns={columns}
            data={data.furthest_behind}
            getRowId={(row) => row.id}
            onRowClick={(row) => goSpoke(row.id)}
            initialSorting={[{ id: "lag_seconds", desc: true }]}
            minWidth="640px"
            emptyLabel="No spokes behind"
          />
        </Panel>

        <Panel className="col-span-5" style={{ gridColumn: "span 5" }}>
          <PanelHead title="hub health" right={`primary ${hub.primary}`} />
          <div className="m flex flex-col gap-3 px-3.5 pt-3 pb-3.5 font-mono text-xs">
            {healthRows.map((row) => (
              <div key={row.name}>
                <div className="flex justify-between gap-2 text-[#9AA6A2]">
                  <span>{row.name}</span>
                  <span style={{ color: row.valueColor }}>{row.value}</span>
                </div>
                <div className="mt-1.5 h-1 bg-[#1A2220]">
                  <div
                    className="h-1"
                    style={{ width: `${Math.max(0, Math.min(100, row.pct))}%`, background: row.color }}
                  />
                </div>
              </div>
            ))}
          </div>
        </Panel>
      </div>

      <ConfirmDialog
        open={skipTarget !== null}
        onOpenChange={(open) => {
          if (!open) setSkipTarget(null)
        }}
        title="Skip this change?"
        description={
          skipTarget ? (
            <>
              Skipping {skipTarget.title} marks it as resolved without applying it. {skipTarget.detail}.
            </>
          ) : undefined
        }
        confirmLabel="Skip change"
        destructive
        onConfirm={() => {
          if (!skipTarget) return
          const batch = skipTarget.batch_id
          skipBatch.mutate(batch, {
            onSuccess: () => {
              toast.success("Change skipped")
              setSkipTarget(null)
            },
            onError: (err) => toast.error(errorMessage(err)),
          })
        }}
      />
    </div>
  )
}
