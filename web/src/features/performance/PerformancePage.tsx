import { useMemo } from "react"
import { useNavigate, useSearch } from "@tanstack/react-router"
import { usePerformanceQuery } from "@/api/queries"
import type { Stage } from "@/api/schema"
import { DataTable } from "@/components/common/DataTable"
import { EmptyState, PageSkeleton } from "@/components/common/Loading"
import { ErrorPanel } from "@/components/common/ErrorPanel"
import { NullValue } from "@/components/common/NullValue"
import { Panel, PanelHead } from "@/components/common/Panel"
import { RangeSwitcher } from "@/components/common/RangeSwitcher"
import { useNow } from "@/components/common/useNow"
import { ApplyTimesChart } from "@/components/charts/ApplyTimesChart"
import { ChangesHeatMap, ConflictsHeatMap } from "@/components/charts/HeatTable"
import { networkColumns } from "./columns"
import {
  fmtCompact,
  fmtInt,
  fmtLatencyMs,
  fmtMinutes,
  fmtPct,
} from "@/lib/format"
import { capacityColor } from "@/lib/state"

const STAGE_META: Record<string, { n: number; name: string; color: string; text: string }> = {
  capture: { n: 1, name: "capture on spoke", color: "var(--chart-stage-capture)", text: "var(--foreground)" },
  batching: { n: 2, name: "waiting to be batched", color: "var(--chart-stage-batching)", text: "var(--foreground)" },
  network: { n: 3, name: "network to hub", color: "var(--chart-stage-network)", text: "var(--background)" },
  hub_queue: { n: 4, name: "queued at hub", color: "var(--chart-stage-queue)", text: "var(--background)" },
  apply: { n: 5, name: "applied at hub", color: "var(--chart-stage-apply)", text: "var(--background)" },
  delivery: { n: 6, name: "delivered to other spokes", color: "var(--chart-stage-delivery)", text: "var(--background)" },
}

function stageMeta(stage: Stage) {
  return (
    STAGE_META[stage.key] ?? {
      n: 99,
      name: stage.label,
      color: "var(--chart-dim)",
      text: "var(--foreground)",
    }
  )
}

function StageBar({
  label,
  stages,
  totalSeconds,
}: {
  label: string
  stages: Stage[]
  totalSeconds: number
}) {
  const total = totalSeconds > 0 ? totalSeconds : stages.reduce((a, s) => a + s.seconds, 0)
  return (
    <div className="grid grid-cols-[56px_1fr_72px] items-center gap-3.5">
      <span className="font-mono text-[13px] text-[#9AA6A2]">{label}</span>
      <div className="flex h-[34px] gap-0.5" role="img" aria-label={`${label} latency by stage: ${stages.map((s) => `${s.label} ${fmtLatencyMs(s.seconds * 1000)}`).join(", ")}`}>
        {stages.length === 0 ? (
          <div className="flex w-full items-center pl-2 text-xs text-[#7F8B87]">no stage timed yet</div>
        ) : (
          stages.map((stage) => {
            const meta = stageMeta(stage)
            const pct = total > 0 ? (stage.seconds / total) * 100 : 0
            return (
              <span
                key={stage.key}
                title={`${stage.label}: ${fmtLatencyMs(stage.seconds * 1000)} (${fmtPct(stage.seconds / total, 0)})`}
                className="flex min-w-[3px] items-center overflow-hidden px-2 font-mono text-[11px] whitespace-nowrap"
                style={{ width: `${pct}%`, background: meta.color, color: meta.text }}
              >
                {pct > 9 ? `${meta.n} ${fmtLatencyMs(stage.seconds * 1000)}` : ""}
              </span>
            )
          })
        )}
      </div>
      {stages.length === 0 ? (
        <span className="text-right text-xs text-[#7F8B87]">not collected</span>
      ) : (
        <span className="text-right font-mono text-lg">{fmtLatencyMs(total * 1000)}</span>
      )}
    </div>
  )
}

export default function PerformancePage() {
  const { range } = useSearch({ from: "/performance" })
  const navigate = useNavigate()
  const query = usePerformanceQuery(range)
  const nowMs = useNow()
  const columns = useMemo(() => networkColumns(), [])

  if (query.isPending) return <PageSkeleton />
  if (query.isError) {
    return (
      <ErrorPanel
        title="Could not load Performance"
        error={query.error}
        onRetry={() => {
          void query.refetch()
        }}
      />
    )
  }

  const data = query.data
  const { latency, apply_times: applyTimes, db, capture, capacity } = data
  const updatedSeconds = Math.max(0, Math.round((nowMs - data.generated_at.getTime()) / 1000))
  const presentKeys = new Set<string>()
  for (const s of latency.p50) presentKeys.add(s.key)
  for (const s of latency.p99) presentKeys.add(s.key)
  const legendStages = [...presentKeys]
    .map((key) => ({ key, label: [...latency.p50, ...latency.p99].find((s) => s.key === key)?.label ?? key, ...stageMeta({ key, label: key, seconds: 0 }) }))
    .sort((a, b) => a.n - b.n)
  const p99Ratio = latency.p50_total_seconds > 0 ? Math.round(latency.p99_total_seconds / latency.p50_total_seconds) : null
  const dbStats = [
    {
      label: "commit queue p99",
      value:
        db.commit_queue_p99_ms === null ? (
          <NullValue />
        ) : (
          <>
            {Number(db.commit_queue_p99_ms.toFixed(1))}
            <span className="text-[#75827D]">ms</span>
          </>
        ),
    },
    {
      label: "lock waits",
      value:
        db.lock_waits_per_min === null ? (
          <NullValue />
        ) : (
          <>
            {fmtInt(db.lock_waits_per_min)}
            <span className="text-[#75827D]">/min</span>
          </>
        ),
    },
    {
      label: "cache hit",
      value:
        db.cache_hit === null ? (
          <NullValue />
        ) : (
          <>
            {Number((db.cache_hit * 100).toFixed(1))}
            <span className="text-[#75827D]">%</span>
          </>
        ),
    },
  ]
  const captureMax = Math.max(...capture.tables.map((t) => t.mean_ms), 0.0001)

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Performance</h1>
        <span className="lbl">
          updated {updatedSeconds}s ago, last {range}
        </span>
        <div className="ml-auto max-[900px]:ml-0">
          <RangeSwitcher
            value={range}
            onChange={(next) => {
              void navigate({ to: "/performance", search: { range: next } })
            }}
          />
        </div>
      </header>

      <div className="grid12">
        <Panel style={{ gridColumn: "span 12" }}>
          <PanelHead
            title="where a change spends its time, from write on a spoke to delivery on every other spoke"
            right={p99Ratio !== null ? `p99 is ${p99Ratio}x p50` : undefined}
          />
          <div className="flex flex-col gap-4 p-4">
            <StageBar label="p50" stages={latency.p50} totalSeconds={latency.p50_total_seconds} />
            <StageBar label="p99" stages={latency.p99} totalSeconds={latency.p99_total_seconds} />
            <div className="m flex flex-wrap gap-x-5.5 gap-y-2 text-xs text-[#9AA6A2]">
              {legendStages.map((stage) => (
                <span key={stage.key} className="inline-flex items-center gap-1.5">
                  <span aria-hidden="true" className="inline-block h-2.5 w-2.5" style={{ background: stage.color }} />
                  {stage.n}. {stage.name}
                </span>
              ))}
            </div>
            {!latency.complete && (
              <div className="lbl" data-testid="latency-incomplete">
                Not all stages are timed yet; only the collected stages are shown.
              </div>
            )}
            {latency.insight && <p className="m-0 max-w-[78ch] text-sm text-[#C9D2CF]">{latency.insight}</p>}
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 7" }}>
          <PanelHead
            title="changes per hour, by channel"
            right={`${fmtInt(data.changes_by_hour.total)} changes`}
          />
          {data.changes_by_hour.rows.length === 0 ? (
            <EmptyState title="No change counts yet" />
          ) : (
            <ChangesHeatMap heat={data.changes_by_hour} />
          )}
          {data.changes_by_table.length > 0 && (
            <div className="lbl border-t border-[#18201E] px-4 py-2 leading-relaxed">
              per day:{" "}
              {data.changes_by_table
                .slice(0, 6)
                .map((b) => `${b.label} ${fmtCompact(b.count)}`)
                .join(" · ")}
            </div>
          )}
        </Panel>

        <Panel style={{ gridColumn: "span 5" }}>
          <PanelHead
            title={`conflicts per table, by zone, ${range}`}
            right={`${fmtInt(data.conflicts.total)} total`}
          />
          {data.conflicts.rows.length === 0 ? (
            <EmptyState title="No conflicts in this range" />
          ) : (
            <ConflictsHeatMap heat={data.conflicts} />
          )}
        </Panel>

        <Panel style={{ gridColumn: "span 4" }}>
          <PanelHead title="batch apply time at hub" right={`${fmtInt(applyTimes.batches)} batches`} />
          <div className="px-4 pt-3.5 pb-3">
            {applyTimes.buckets.length === 0 ? (
              <EmptyState title="No apply batches yet" />
            ) : (
              <ApplyTimesChart buckets={applyTimes.buckets} />
            )}
            <div className="mt-4">
              <div className="m flex justify-between">
                <span className="lbl">fast set-based path</span>
                <span className="text-xs">
                  {applyTimes.fast_path_share === null ? <NullValue /> : fmtPct(applyTimes.fast_path_share, 1)}
                </span>
              </div>
              {applyTimes.fast_path_share !== null && (
                <div className="mt-1.5 flex h-2 gap-0.5">
                  <span style={{ width: `${Math.max(0, Math.min(100, applyTimes.fast_path_share * 100))}%`, background: "#2C5244" }} />
                  <span className="flex-1 bg-[#FBBF24]" />
                </div>
              )}
              {applyTimes.fast_path_note && <div className="lbl mt-1.5">{applyTimes.fast_path_note}</div>}
            </div>
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 4" }}>
          <PanelHead title="hub database pressure" right={db.source} />
          <div className="grid grid-cols-3 gap-px border-b border-[#1E2624] bg-[#1E2624]">
            {dbStats.map((stat) => (
              <div key={stat.label} className="bg-[#111615] px-3.5 py-3">
                <div className="lbl">{stat.label}</div>
                <div className="m mt-1 font-mono text-xl">{stat.value}</div>
              </div>
            ))}
          </div>
          <div className="px-3.5 pt-2.5 pb-3">
            <div className="lbl mb-2">slowest statements, total time</div>
            {db.statements.length === 0 ? (
              <div className="border border-[#1E2624] bg-[#0C100F] px-3 py-3 font-mono text-xs text-[#7F8B87]">
                {db.statements_note || "no statements recorded yet"}
              </div>
            ) : (
              db.statements.map((st) => (
                <div key={st.text} className="border-b border-[#18201E] py-2 last:border-b-0">
                  <div className="m overflow-hidden text-ellipsis whitespace-nowrap text-xs text-[#C9D2CF]">
                    {st.text}
                  </div>
                  <div className="m mt-0.75 flex justify-between text-[11px] text-[#7F8B87]">
                    <span>
                      {fmtCompact(st.calls)} calls, {Number(st.mean_ms.toFixed(2))}ms avg
                    </span>
                    <span className="text-[#E8EEEC]">{fmtMinutes(st.total_seconds)}</span>
                  </div>
                </div>
              ))
            )}
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 4" }}>
          <PanelHead title="capture cost on spokes" right="added to each app write" />
          <div className="grid grid-cols-1 gap-px border-b border-[#1E2624] bg-[#1E2624]">
            <div className="bg-[#111615] px-3.5 py-3">
              <div className="lbl">mean per write</div>
              <div className="m mt-1 font-mono text-xl">
                {capture.mean_ms === null ? (
                  <NullValue />
                ) : (
                  <>
                    {Number(capture.mean_ms.toFixed(2))}
                    <span className="text-[#75827D]">ms</span>
                  </>
                )}
              </div>
            </div>
          </div>
          <div className="px-3.5 pt-2.5 pb-3">
            <div className="lbl mb-2">most expensive tables, mean</div>
            {capture.tables.length === 0 ? (
              <div className="lbl">per-table capture cost not collected</div>
            ) : (
              capture.tables.map((t) => (
                <div key={t.table} className="py-[7px]">
                  <div className="m flex justify-between text-xs">
                    <span className="text-[#C9D2CF]">{t.table}</span>
                    <span>{Number(t.mean_ms.toFixed(1))}ms</span>
                  </div>
                  <div className="mt-1.5 h-1 bg-[#1A2220]">
                    <div
                      className="h-1"
                      style={{
                        width: `${Math.max(2, Math.min(100, (t.mean_ms / captureMax) * 100))}%`,
                        background: t.mean_ms === captureMax ? "#FBBF24" : "#2C5244",
                      }}
                    />
                  </div>
                  {t.note && <div className="lbl mt-1">{t.note}</div>}
                </div>
              ))
            )}
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 7" }}>
          <PanelHead title="network, heaviest spokes" right={`${data.network.length} heaviest spokes`} />
          <DataTable
            columns={columns}
            data={data.network}
            getRowId={(row) => row.spoke}
            onRowClick={(row) => {
              void navigate({ to: "/spokes/$spokeId", params: { spokeId: row.spoke } })
            }}
            minWidth="640px"
            emptyLabel="No network samples"
          />
        </Panel>

        <Panel style={{ gridColumn: "span 5" }}>
          <PanelHead title="capacity" right="at today's peak" />
          <div className="flex flex-col gap-3.5 px-3.5 pt-3 pb-3.5">
            {capacity.length === 0 ? (
              <EmptyState title="No capacity data" />
            ) : (
              capacity.map((item) => {
                const color = capacityColor(item.level, item.key)
                return (
                  <div key={item.key}>
                    <div className="flex items-baseline justify-between gap-2.5">
                      <span className="text-[13px] text-[#C9D2CF]">{item.label}</span>
                      <span
                        className="m font-mono text-base"
                        style={{ color: item.level === "ok" ? "#E8EEEC" : color }}
                      >
                        {item.value}
                      </span>
                    </div>
                    <div className="relative mt-1.5 h-2 bg-[#1A2220]">
                      <div
                        className="h-2"
                        style={{ width: `${Math.max(0, Math.min(100, item.ratio * 100))}%`, background: color }}
                      />
                      {item.marker !== null && (
                        <span
                          aria-hidden="true"
                          className="absolute top-[-3px] h-3.5 w-0.5 bg-[#E8EEEC]"
                          style={{ left: `${Math.max(0, Math.min(100, item.marker * 100))}%` }}
                        />
                      )}
                    </div>
                    {item.note && <div className="lbl mt-1.25">{item.note}</div>}
                  </div>
                )
              })
            )}
          </div>
        </Panel>
      </div>
    </div>
  )
}
